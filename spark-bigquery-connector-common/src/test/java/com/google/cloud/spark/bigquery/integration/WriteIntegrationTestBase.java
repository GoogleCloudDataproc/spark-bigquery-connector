/*
 * Copyright 2018 Google Inc. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.cloud.spark.bigquery.integration;

import static com.google.cloud.spark.bigquery.integration.DataTypeTestValues.SCALAR_TYPES;
import static com.google.common.truth.Truth.assertThat;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeThat;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.Field.Mode;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.RangePartitioning;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.spark.bigquery.PartitionOverwriteMode;
import com.google.cloud.spark.bigquery.SchemaConverters;
import com.google.cloud.spark.bigquery.SchemaConvertersConfiguration;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig.WriteMethod;
import com.google.cloud.spark.bigquery.integration.DataTypeTestValues.ScalarType;
import com.google.cloud.spark.bigquery.integration.model.Data;
import com.google.cloud.spark.bigquery.integration.model.Friend;
import com.google.cloud.spark.bigquery.integration.model.Link;
import com.google.cloud.spark.bigquery.integration.model.Person;
import com.google.cloud.spark.bigquery.integration.model.RangeData;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Streams;
import com.google.inject.ProvisionException;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.spark.ml.PipelineModel;
import org.apache.spark.ml.Transformer;
import org.apache.spark.ml.feature.MinMaxScaler;
import org.apache.spark.ml.feature.MinMaxScalerModel;
import org.apache.spark.ml.feature.VectorAssembler;
import org.apache.spark.ml.linalg.SQLDataTypes;
import org.apache.spark.ml.linalg.Vector;
import org.apache.spark.package$;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hamcrest.CoreMatchers;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import scala.Some;

abstract class WriteIntegrationTestBase extends SparkBigQueryIntegrationTestBase {

  private static final TimeZone DEFAULT_TZ = TimeZone.getDefault();
  protected final SparkBigQueryConfig.WriteMethod writeMethod;
  protected Class<? extends Exception> expectedExceptionOnExistingTable;
  protected BigQuery bq;
  protected Optional<DataType> timeStampNTZType;

  public WriteIntegrationTestBase(SparkBigQueryConfig.WriteMethod writeMethod) {
    this(writeMethod, IllegalArgumentException.class, Optional.empty());
  }

  public WriteIntegrationTestBase(
      SparkBigQueryConfig.WriteMethod writeMethod, DataType timeStampNTZType) {
    this(writeMethod, IllegalArgumentException.class, Optional.of(timeStampNTZType));
  }

  public WriteIntegrationTestBase(
      SparkBigQueryConfig.WriteMethod writeMethod,
      Class<? extends Exception> expectedExceptionOnExistingTable,
      Optional<DataType> timeStampNTZType) {
    super();
    this.writeMethod = writeMethod;
    this.expectedExceptionOnExistingTable = expectedExceptionOnExistingTable;
    this.bq = BigQueryOptions.getDefaultInstance().getService();
    this.timeStampNTZType = timeStampNTZType;
  }

  private Metadata metadata(Map<String, String> map) {
    MetadataBuilder metadata = new MetadataBuilder();
    map.forEach((key, value) -> metadata.putString(key, value));
    return metadata.build();
  }

  @Before
  public void createTestTableName() {
    // have a fresh table for each test
    this.testTable = "test_" + System.nanoTime();
  }

  @After
  public void resetDefaultTimeZone() {
    TimeZone.setDefault(DEFAULT_TZ);
  }

  private String createDiffInSchemaDestTable(String schema) {
    String destTableName = TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_NAME + "_" + System.nanoTime();
    IntegrationTestUtils.runQuery(String.format(schema, testDataset, destTableName));
    return destTableName;
  }

  // Write tests. We have four save modes: Append, ErrorIfExists, Ignore and
  // Overwrite. For each there are two behaviours - the table exists or not.
  // See more at http://spark.apache.org/docs/2.3.2/api/java/org/apache/spark/sql/SaveMode.html

  protected Dataset<Row> initialData() {
    return spark
        .createDataset(
            Arrays.asList(
                new Person(
                    "Abc",
                    Arrays.asList(new Friend(10, Arrays.asList(new Link("www.abc.com"))))), //
                new Person(
                    "Def", Arrays.asList(new Friend(12, Arrays.asList(new Link("www.def.com")))))),
            Encoders.bean(Person.class))
        .toDF();
  }

  protected Dataset<Row> additonalData() {
    return spark
        .createDataset(
            Arrays.asList(
                new Person(
                    "Xyz", Arrays.asList(new Friend(10, Arrays.asList(new Link("www.xyz.com"))))),
                new Person(
                    "Pqr", Arrays.asList(new Friend(12, Arrays.asList(new Link("www.pqr.com")))))),
            Encoders.bean(Person.class))
        .toDF();
  }

  protected int testTableNumberOfRows() throws InterruptedException {
    return testTableNumberOfRows(testTable);
  }

  protected int testTableNumberOfRows(String table) throws InterruptedException {
    String query = String.format("select * from %s.%s", testDataset.toString(), table);
    return (int) bq.query(QueryJobConfiguration.of(query)).getTotalRows();
  }

  private StandardTableDefinition testPartitionedTableDefinition() {
    return bq.getTable(testDataset.toString(), testTable + "_partitioned").getDefinition();
  }

  protected void writeToBigQueryAvroFormat(
      Dataset<Row> df, SaveMode mode, String writeAtLeastOnce) {
    writeToBigQuery(df, mode, "avro", writeAtLeastOnce);
  }

  protected void writeToBigQuery(Dataset<Row> df, SaveMode mode, String format) {
    writeToBigQuery(df, mode, format, "False");
  }

  protected void writeToBigQuery(
      Dataset<Row> df, SaveMode mode, String format, String writeAtLeastOnce) {
    df.write()
        .format("bigquery")
        .mode(mode)
        .option("table", fullTableName())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("intermediateFormat", format)
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .save();
  }

  Dataset<Row> readAllTypesTable() {
    return spark
        .read()
        .format("bigquery")
        .option("dataset", testDataset.toString())
        .option("table", TestConstants.ALL_TYPES_TABLE_NAME)
        .load();
  }

  private void writeToBigQuery_AppendSaveMode_Internal(String writeAtLeastOnce)
      throws InterruptedException {
    // initial write
    writeToBigQueryAvroFormat(initialData(), SaveMode.Append, writeAtLeastOnce);
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();
    // second write
    writeToBigQueryAvroFormat(additonalData(), SaveMode.Append, writeAtLeastOnce);
    assertThat(testTableNumberOfRows()).isEqualTo(4);
    assertThat(additionalDataValuesExist()).isTrue();
  }

  @Test
  public void testWriteToBigQuery_AppendSaveMode() throws InterruptedException {
    writeToBigQuery_AppendSaveMode_Internal("False");
  }

  @Test
  public void testWriteToBigQuery_AppendSaveMode_AtLeastOnce() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeToBigQuery_AppendSaveMode_Internal("True");
  }

  private void writeToBigQuery_WithTableLabels_Internal(String writeAtLeastOnce) {
    Dataset<Row> df = initialData();

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("table", fullTableName())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("intermediateFormat", "avro")
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .option("bigQueryTableLabel.alice", "bob")
        .option("bigQueryTableLabel.foo", "bar")
        .save();

    Table bigQueryTable = bq.getTable(testDataset.toString(), testTable);
    Map<String, String> tableLabels = bigQueryTable.getLabels();
    assertEquals(2, tableLabels.size());
    assertEquals("bob", tableLabels.get("alice"));
    assertEquals("bar", tableLabels.get("foo"));
  }

  @Test
  public void testWriteToBigQuery_WithTableLabels() {
    writeToBigQuery_WithTableLabels_Internal("False");
  }

  @Test
  public void testWriteToBigQuery_WithTableLabels_AtLeastOnce() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeToBigQuery_WithTableLabels_Internal("True");
  }

  private void writeToBigQuery_EnableListInference_Internal(String writeAtLeastOnce)
      throws InterruptedException {
    Dataset<Row> df = initialData();
    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("table", fullTableName())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("intermediateFormat", "parquet")
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .option("enableListInference", true)
        .save();

    Dataset<Row> readDF =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    SchemaConverters sc = SchemaConverters.from(SchemaConvertersConfiguration.createDefault());
    Schema initialSchema = sc.toBigQuerySchema(df.schema());
    Schema readSchema = sc.toBigQuerySchema(readDF.schema());
    assertEquals(initialSchema, readSchema);
  }

  @Test
  public void testWriteToBigQuery_EnableListInference() throws InterruptedException {
    writeToBigQuery_EnableListInference_Internal("False");
  }

  @Test
  public void testWriteToBigQuery_EnableListInference_AtLeastOnce() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeToBigQuery_EnableListInference_Internal("True");
  }

  private void writeToBigQuery_ErrorIfExistsSaveMode_Internal(String writeAtLeastOnce)
      throws InterruptedException {
    // initial write
    writeToBigQueryAvroFormat(initialData(), SaveMode.ErrorIfExists, writeAtLeastOnce);
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();
    assertThrows(
        expectedExceptionOnExistingTable,
        () -> writeToBigQueryAvroFormat(additonalData(), SaveMode.ErrorIfExists, writeAtLeastOnce));
  }

  @Test
  public void testWriteToBigQuery_ErrorIfExistsSaveMode() throws InterruptedException {
    writeToBigQuery_ErrorIfExistsSaveMode_Internal("False");
  }

  @Test
  public void testWriteToBigQuery_ErrorIfExistsSaveMode_AtLeastOnce() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeToBigQuery_ErrorIfExistsSaveMode_Internal("True");
  }

  private void writeToBigQuery_IgnoreSaveMode_Internal(String writeAtLeastOnce)
      throws InterruptedException {
    // initial write
    writeToBigQueryAvroFormat(initialData(), SaveMode.Ignore, writeAtLeastOnce);
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();
    // second write
    writeToBigQueryAvroFormat(additonalData(), SaveMode.Ignore, writeAtLeastOnce);
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();
    assertThat(additionalDataValuesExist()).isFalse();
  }

  @Test
  public void testWriteToBigQuery_IgnoreSaveMode() throws InterruptedException {
    writeToBigQuery_IgnoreSaveMode_Internal("False");
  }

  @Test
  public void testWriteToBigQuery_IgnoreSaveMode_AtLeastOnce() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeToBigQuery_IgnoreSaveMode_Internal("True");
  }

  private void writeToBigQuery_OverwriteSaveMode_Internal(String writeAtLeastOnce)
      throws InterruptedException {
    // initial write
    writeToBigQueryAvroFormat(initialData(), SaveMode.Overwrite, writeAtLeastOnce);
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();

    // Adding a two minute cushion as the data takes some time to move from buffer to the actual
    // table. Without this cushion, get the following error:
    // "UPDATE or DELETE statement over {DestinationTable} would affect rows in the streaming
    // buffer, which is not supported"
    Thread.sleep(120 * 1000);

    // second write
    writeToBigQueryAvroFormat(additonalData(), SaveMode.Overwrite, writeAtLeastOnce);
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isFalse();
    assertThat(additionalDataValuesExist()).isTrue();
  }

  @Test
  public void testWriteToBigQuery_OverwriteSaveMode() throws InterruptedException {
    writeToBigQuery_OverwriteSaveMode_Internal("False");
  }

  @Test
  public void testWriteToBigQuery_OverwriteSaveMode_AtLeastOnce() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeToBigQuery_OverwriteSaveMode_Internal("True");
  }

  @Test
  public void testWriteToBigQuery_AvroFormat() throws InterruptedException {
    writeToBigQuery(initialData(), SaveMode.ErrorIfExists, "avro");
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();
  }

  private void writeToBigQuerySimplifiedApi_Internal(String writeAtLeastOnce)
      throws InterruptedException {
    initialData()
        .write()
        .format("bigquery")
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .save(fullTableName());
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();
  }

  @Test
  public void testWriteToBigQuerySimplifiedApi() throws InterruptedException {
    writeToBigQuerySimplifiedApi_Internal("False");
  }

  @Test
  public void testWriteToBigQuerySimplifiedApi_AtLeastOnce() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeToBigQuerySimplifiedApi_Internal("True");
  }

  @Test
  public void testWriteToBigQueryAddingTheSettingsToSparkConf() throws InterruptedException {
    spark.conf().set("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET);
    initialData()
        .write()
        .format("bigquery")
        .option("table", fullTableName())
        .option("writeMethod", writeMethod.toString())
        .save();
    assertThat(testTableNumberOfRows()).isEqualTo(2);
    assertThat(initialDataValuesExist()).isTrue();
  }

  private void directWriteToBigQueryWithDiffInSchema_Internal(String writeAtLeastOnce)
      throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName = createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(0);
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("table", testDataset + "." + TestConstants.DIFF_IN_SCHEMA_SRC_TABLE_NAME)
            .load();

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .save(testDataset + "." + destTableName);
    numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testDirectWriteToBigQueryWithDiffInSchema() throws Exception {
    directWriteToBigQueryWithDiffInSchema_Internal("False");
  }

  @Test
  public void testDirectWriteToBigQueryWithDiffInSchema_AtLeastOnce() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    directWriteToBigQueryWithDiffInSchema_Internal("True");
  }

  private void directWriteToBigQueryWithDiffInSchemaAndDisableModeCheck_Internal(
      String writeAtLeastOnce) throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName = createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE);
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("table", testDataset + "." + TestConstants.DIFF_IN_SCHEMA_SRC_TABLE_NAME)
            .load();

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .option("enableModeCheckForSchemaFields", false)
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testDirectWriteToBigQueryWithDiffInSchemaAndDisableModeCheck() throws Exception {
    directWriteToBigQueryWithDiffInSchemaAndDisableModeCheck_Internal("False");
  }

  @Test
  public void testDirectWriteToBigQueryWithDiffInSchemaAndDisableModeCheck_AtLeastOnce()
      throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    directWriteToBigQueryWithDiffInSchemaAndDisableModeCheck_Internal("True");
  }

  private void directWriteToBigQueryWithDiffInDescription_Internal(String writeAtLeastOnce)
      throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName = createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(0);
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option(
                "table",
                testDataset + "." + TestConstants.DIFF_IN_SCHEMA_SRC_TABLE_NAME_WITH_DESCRIPTION)
            .load();

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .save(testDataset + "." + destTableName);
    numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testDirectWriteToBigQueryWithDiffInDescription() throws Exception {
    directWriteToBigQueryWithDiffInDescription_Internal("False");
  }

  @Test
  public void testDirectWriteToBigQueryWithDiffInDescription_AtLeastOnce() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    directWriteToBigQueryWithDiffInDescription_Internal("True");
  }

  @Test
  public void testInDirectWriteToBigQueryWithDiffInSchemaAndModeCheck() throws Exception {
    assumeThat(writeMethod, equalTo(SparkBigQueryConfig.WriteMethod.INDIRECT));
    String destTableName = createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE);
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("table", testDataset + "." + TestConstants.DIFF_IN_SCHEMA_SRC_TABLE_NAME)
            .load();

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("writeMethod", writeMethod.toString())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("enableModeCheckForSchemaFields", true)
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testIndirectWriteToBigQueryWithDiffInSchemaNullableFieldAndDisableModeCheck()
      throws Exception {
    assumeThat(writeMethod, equalTo(SparkBigQueryConfig.WriteMethod.INDIRECT));
    String destTableName = createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE);
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("table", testDataset + "." + TestConstants.DIFF_IN_SCHEMA_SRC_TABLE_NAME)
            .load();

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("writeMethod", writeMethod.toString())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("enableModeCheckForSchemaFields", false)
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testInDirectWriteToBigQueryWithDiffInDescription() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    String destTableName = createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE);
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option(
                "table",
                testDataset + "." + TestConstants.DIFF_IN_SCHEMA_SRC_TABLE_NAME_WITH_DESCRIPTION)
            .load();

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testInDirectWriteToBigQueryWithStreaming() throws TimeoutException, IOException {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));

    // Skipping test for spark 4: only works for spark 3 for now.
    String sparkVersion = package$.MODULE$.SPARK_VERSION();
    Assume.assumeThat(sparkVersion, CoreMatchers.startsWith("3."));

    // Write the input to Spark's default file system (the local disk in local mode), where the
    // executors can read it when the tests run on a cluster.
    org.apache.hadoop.fs.Path inputDir =
        new org.apache.hadoop.fs.Path("/tmp/bq_integration_test_input_" + System.nanoTime());
    org.apache.hadoop.fs.FileSystem fs =
        inputDir.getFileSystem(spark.sparkContext().hadoopConfiguration());
    try {
      try (OutputStream out =
          fs.create(new org.apache.hadoop.fs.Path(inputDir, "test_data_for_streaming.json"))) {
        out.write("{\"name\": \"spark\", \"age\": 100}".getBytes(StandardCharsets.UTF_8));
      }

      StructType schema =
          new StructType().add("name", DataTypes.StringType).add("age", DataTypes.LongType);
      Dataset<Row> df =
          spark.readStream().option("multiline", "true").schema(schema).json(inputDir.toString());

      String destTableName = testDataset + "." + "test_stream_json_" + System.nanoTime();
      String checkPointLocation =
          Files.createTempDirectory("bq_integration_test_checkpoint").toString();

      StreamingQuery writeStream =
          df.writeStream()
              .format("bigquery")
              .outputMode(OutputMode.Append())
              .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
              .option("checkpointLocation", checkPointLocation)
              .option("table", destTableName)
              .start();
      writeStream.processAllAvailable();
      writeStream.stop();

      List<Row> rows = spark.read().format("bigquery").load(destTableName).collectAsList();
      assertThat(rows).hasSize(1);
      Row row = rows.get(0);
      assertThat(row.getString(0)).isEqualTo("spark");
      assertThat(row.getLong(1)).isEqualTo(100L);
    } finally {
      fs.delete(inputDir, true);
    }
  }

  @Test
  public void testInDirectWriteToBigQueryWithStreaming_AllTypes()
      throws IOException, TimeoutException {
    // Skipping test for spark 4: only works for spark 3.5 for now.
    String sparkVersion = package$.MODULE$.SPARK_VERSION();
    Assume.assumeThat(sparkVersion, CoreMatchers.startsWith("3.5"));

    StructType schema = TestConstants.ALL_TYPES_TABLE_SCHEMA;
    Row row = TestConstants.ALL_TYPES_TABLE_ROW;
    List<Row> rawRows = Collections.nCopies(20, row);

    Dataset<Row> normalizedDF = spark.createDataFrame(rawRows, schema);
    List<Row> rows = normalizedDF.collectAsList();

    // Stream the rows from files on Spark's default file system (the local disk in local mode),
    // where the executors can read them when the tests run on a cluster. Unlike MemoryStream, this
    // doesn't call Scala collection APIs, which differ between Scala 2.12 and 2.13.
    org.apache.hadoop.fs.Path inputDir =
        new org.apache.hadoop.fs.Path(
            "/tmp/bq_integration_test_streaming_input_" + System.nanoTime());
    org.apache.hadoop.fs.FileSystem fs =
        inputDir.getFileSystem(spark.sparkContext().hadoopConfiguration());
    try {
      normalizedDF.write().parquet(inputDir.toString());
      Dataset<Row> streamingDF = spark.readStream().schema(schema).parquet(inputDir.toString());

      String destTableName = testDataset + "." + "test_streaming_allTypes" + System.nanoTime();
      String checkPointLocation =
          Files.createTempDirectory("bq_integration_test_streaming_checkpoint").toString();

      StreamingQuery writeStream =
          streamingDF
              .writeStream()
              .format("bigquery")
              .outputMode(OutputMode.Append())
              .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
              .option("checkpointLocation", checkPointLocation)
              .option("table", destTableName)
              .start();
      writeStream.processAllAvailable();
      writeStream.stop();

      List<Row> readRows = spark.read().format("bigquery").load(destTableName).collectAsList();
      assertThat(readRows).hasSize(20);
      assertThat(readRows.get(0)).isEqualTo(rows.get(0));
    } finally {
      fs.delete(inputDir, true);
    }
  }

  private void writeDFNullableToBigQueryNullable_Internal(String writeAtLeastOnce)
      throws Exception {
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_NULLABLE_FIELD);
    StructType srcSchema =
        structType(StructField.apply("int_null", DataTypes.IntegerType, true, Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create(25), RowFactory.create((Object) null));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(2);
  }

  @Test
  public void testWriteDFNullableToBigQueryNullable() throws Exception {
    writeDFNullableToBigQueryNullable_Internal("False");
  }

  @Test
  public void testWriteDFNullableToBigQueryNullable_AtLeastOnce() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeDFNullableToBigQueryNullable_Internal("True");
  }

  private void writeDFNullableWithNonNullDataToBigQueryRequired_Internal(String writeAtLeastOnce)
      throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_REQUIRED_FIELD);
    StructType srcSchema =
        structType(StructField.apply("int_req", DataTypes.IntegerType, true, Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create(25));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("writeAtLeastOnce", writeAtLeastOnce)
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testWriteDFNullableWithNonNullDataToBigQueryRequired() throws Exception {
    writeDFNullableWithNonNullDataToBigQueryRequired_Internal("False");
  }

  @Test
  public void testWriteDFNullableWithNonNullDataToBigQueryRequired_AtLeastOnce() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    writeDFNullableWithNonNullDataToBigQueryRequired_Internal("True");
  }

  @Test
  public void testWriteNullableDFWithNullDataToBigQueryRequired() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_REQUIRED_FIELD);
    StructType srcSchema =
        structType(StructField.apply("int_req", DataTypes.IntegerType, true, Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create((Object) null));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    Assert.assertThrows(
        "INVALID_ARGUMENT: Errors found while processing rows.",
        Exception.class,
        () ->
            df.write()
                .format("bigquery")
                .mode(SaveMode.Append)
                .option("writeMethod", writeMethod.toString())
                .save(testDataset + "." + destTableName));
  }

  @Test
  public void testWriteNullableDFToBigQueryRepeated() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_REPEATED_FIELD);
    StructType srcSchema =
        structType(StructField.apply("int_rep", DataTypes.IntegerType, true, Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create(10));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    Assert.assertThrows(
        ProvisionException.class,
        () ->
            df.write()
                .format("bigquery")
                .mode(SaveMode.Append)
                .option("writeMethod", writeMethod.toString())
                .save(testDataset + "." + destTableName));
  }

  @Test
  public void testWriteRequiredDFToBigQueryNullable() throws Exception {
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_NULLABLE_FIELD);
    StructType srcSchema =
        structType(StructField.apply("int_null", DataTypes.IntegerType, false, Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create(25));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testWriteRequiredDFToBigQueryRequired() throws Exception {
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_REQUIRED_FIELD);
    StructType srcSchema =
        structType(StructField.apply("int_req", DataTypes.IntegerType, false, Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create(25));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save(testDataset + "." + destTableName);
    int numOfRows = testTableNumberOfRows(destTableName);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testWriteRequiredDFToBigQueryRepeated() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_REPEATED_FIELD);
    StructType srcSchema =
        structType(StructField.apply("int_rep", DataTypes.IntegerType, false, Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create(10));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    Assert.assertThrows(
        ProvisionException.class,
        () ->
            df.write()
                .format("bigquery")
                .mode(SaveMode.Append)
                .option("writeMethod", writeMethod.toString())
                .save(testDataset + "." + destTableName));
  }

  @Test
  public void testWriteRepeatedDFToBigQueryNullable() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_NULLABLE_FIELD);
    StructType srcSchema =
        structType(
            StructField.apply(
                "int_null",
                DataTypes.createArrayType(DataTypes.IntegerType),
                true,
                Metadata.empty()));
    List<Row> rows =
        Arrays.asList(RowFactory.create(Arrays.asList(1, 2)), RowFactory.create((Object) null));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    Assert.assertThrows(
        ProvisionException.class,
        () ->
            df.write()
                .format("bigquery")
                .mode(SaveMode.Append)
                .option("writeMethod", writeMethod.toString())
                .save(testDataset + "." + destTableName));
  }

  @Test
  public void testWriteRepeatedDFToBigQueryRequired() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_REQUIRED_FIELD);
    StructType srcSchema =
        structType(
            StructField.apply(
                "int_req",
                DataTypes.createArrayType(DataTypes.IntegerType),
                true,
                Metadata.empty()));
    List<Row> rows = Arrays.asList(RowFactory.create(Arrays.asList(1, 2)));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    Assert.assertThrows(
        ProvisionException.class,
        () ->
            df.write()
                .format("bigquery")
                .mode(SaveMode.Append)
                .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
                .option("writeMethod", writeMethod.toString())
                .save(testDataset + "." + destTableName));
  }

  @Test
  public void testWriteRepeatedDFToBigQueryRepeated() {
    String destTableName =
        createDiffInSchemaDestTable(TestConstants.DIFF_IN_SCHEMA_DEST_TABLE_WITH_REPEATED_FIELD);
    StructType srcSchema =
        structType(
            StructField.apply(
                "int_rep",
                DataTypes.createArrayType(DataTypes.IntegerType),
                true,
                Metadata.empty()));
    List<Row> rows =
        Arrays.asList(RowFactory.create(Arrays.asList(1, 2)), RowFactory.create((Object) null));
    Dataset<Row> df = spark.createDataFrame(rows, srcSchema);

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save(testDataset + "." + destTableName);
  }

  @Test
  public void testWriteToBigQueryPartitionedAndClusteredTable() {
    // partition write not supported in BQ Storage Write API
    assumeThat(writeMethod, equalTo(SparkBigQueryConfig.WriteMethod.INDIRECT));

    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("table", TestConstants.LIBRARIES_PROJECTS_TABLE)
            .load()
            .where("platform = 'Sublime'");

    df.write()
        .format("bigquery")
        .option("table", fullTableNamePartitioned())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("partitionField", "created_timestamp")
        .option("clusteredFields", "platform")
        .option("writeMethod", writeMethod.toString())
        .mode(SaveMode.Overwrite)
        .save();

    StandardTableDefinition tableDefinition = testPartitionedTableDefinition();
    assertThat(tableDefinition.getTimePartitioning().getField()).isEqualTo("created_timestamp");
    assertThat(tableDefinition.getClustering().getFields()).contains("platform");
  }

  @Test
  public void testWriteToBigQueryClusteredTable() {
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("table", TestConstants.LIBRARIES_PROJECTS_TABLE)
            .load()
            .where("platform = 'Sublime'");

    df.write()
        .format("bigquery")
        .option("table", fullTableName())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("clusteredFields", "platform")
        .option("writeMethod", writeMethod.toString())
        .mode(SaveMode.Append)
        .save();

    StandardTableDefinition tableDefinition =
        bq.getTable(testDataset.toString(), testTable).getDefinition();
    assertThat(tableDefinition.getClustering().getFields()).contains("platform");
  }

  @Test
  public void testWriteWithTableLabels() throws Exception {
    Dataset<Row> df = initialData();
    spark.conf().set("bigQueryTableLabel.foo", "bar");
    df.write()
        .format("bigquery")
        .option("writeMethod", writeMethod.toString())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .save();
    spark.conf().unset("bigQueryTableLabel.foo");

    Table table =
        IntegrationTestUtils.getBigquery().getTable(TableId.of(testDataset.toString(), testTable));
    assertThat(table).isNotNull();
    Map<String, String> labels = table.getLabels();
    assertThat(labels).isNotNull();
    assertThat(labels).containsEntry("foo", "bar");
  }

  protected Dataset<Row> overwriteSinglePartition(StructField dateField) {
    // The direct write method creates its temporary table from the destination table ID, which
    // datePartition turns into a partition decorator that table IDs can't contain.
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    // create partitioned table
    TableId tableId = TableId.of(testDataset.toString(), testTable);
    Schema schema =
        Schema.of(
            Field.of("the_date", LegacySQLTypeName.DATE),
            Field.of("some_text", LegacySQLTypeName.STRING));
    TimePartitioning timePartitioning =
        TimePartitioning.newBuilder(TimePartitioning.Type.DAY).setField("the_date").build();
    StandardTableDefinition tableDefinition =
        StandardTableDefinition.newBuilder()
            .setSchema(schema)
            .setTimePartitioning(timePartitioning)
            .build();
    bq.create(TableInfo.of(tableId, tableDefinition));
    // entering the data
    try {
      bq.query(
          QueryJobConfiguration.of(
              String.format(
                  "insert into `"
                      + fullTableName()
                      + "` (the_date, some_text) values ('2020-07-01', 'foo'), ('2020-07-02',"
                      + " 'bar')")));
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }

    // overrding a single partition
    List<Row> rows = Arrays.asList(RowFactory.create(Date.valueOf("2020-07-01"), "baz"));
    StructType newDataSchema =
        new StructType(
            new StructField[] {
              dateField, new StructField("some_text", DataTypes.StringType, true, Metadata.empty())
            });
    Dataset<Row> newDataDF = spark.createDataFrame(rows, newDataSchema);

    newDataDF
        .write()
        .format("bigquery")
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("datePartition", "20200701")
        .mode("overwrite")
        .save(fullTableName());

    Dataset<Row> resultDF = spark.read().format("bigquery").load(fullTableName());
    List<Row> result = resultDF.sort("the_date").collectAsList();

    assertThat(result)
        .containsExactly(
            RowFactory.create(Date.valueOf("2020-07-01"), "baz"),
            RowFactory.create(Date.valueOf("2020-07-02"), "bar"))
        .inOrder();

    return resultDF;
  }

  @Test
  public void testOverwriteSinglePartition() {
    overwriteSinglePartition(
        new StructField("the_date", DataTypes.DateType, true, Metadata.empty()));
  }

  @Test
  public void testOverwriteSinglePartitionWithComment() {
    String comment = "the partition field";
    Dataset<Row> resultDF =
        overwriteSinglePartition(
            new StructField("the_date", DataTypes.DateType, true, Metadata.empty())
                .withComment(comment));
    assertThat(resultDF.schema().fields()[0].getComment()).isEqualTo(Some.apply(comment));
  }

  @Test
  public void testWriteToBigQueryWithDescription() {
    String testDescription = "test description";
    String testComment = "test comment";

    Metadata metadata = Metadata.fromJson("{\"description\": \"" + testDescription + "\"}");

    StructType[] schemas =
        new StructType[] {
          structType(new StructField("c1", DataTypes.IntegerType, true, metadata)),
          structType(
              new StructField("c1", DataTypes.IntegerType, true, Metadata.empty())
                  .withComment(testComment)),
          structType(
              new StructField("c1", DataTypes.IntegerType, true, metadata)
                  .withComment(testComment)),
          structType(new StructField("c1", DataTypes.IntegerType, true, Metadata.empty()))
        };

    String[] readValues = new String[] {testDescription, testComment, testComment, null};

    for (int i = 0; i < schemas.length; i++) {
      List<Row> data = Arrays.asList(RowFactory.create(100), RowFactory.create(200));

      Dataset<Row> descriptionDF = spark.createDataFrame(data, schemas[i]);

      descriptionDF
          .write()
          .format("bigquery")
          .mode(SaveMode.Overwrite)
          .option("table", fullTableName() + "_" + i)
          .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
          .option("intermediateFormat", "parquet")
          .option("writeMethod", writeMethod.toString())
          .save();

      Dataset<Row> readDF =
          spark
              .read()
              .format("bigquery")
              .option("dataset", testDataset.toString())
              .option("table", testTable + "_" + i)
              .load();

      Optional<String> description =
          SchemaConverters.getDescriptionOrCommentOfField(
              readDF.schema().fields()[0], Optional.empty());

      if (readValues[i] != null) {
        assertThat(description.isPresent()).isTrue();
        assertThat(description.orElse("")).isEqualTo(readValues[i]);
      } else {
        assertThat(description.isPresent()).isFalse();
      }
    }
  }

  @Test
  public void testWriteEmptyDataFrame() throws Exception {
    Dataset<Row> df = spark.createDataFrame(Collections.emptyList(), Link.class);
    writeToBigQueryAvroFormat(df, SaveMode.Append, "False");
    assertThat(testTableNumberOfRows()).isEqualTo(0);
  }

  protected StructType structType(StructField... fields) {
    return new StructType(fields);
  }

  @Test
  public void testPartition_Hourly() {
    testPartition("HOUR");
  }

  @Test
  public void testPartition_Daily() {
    testPartition("DAY");
  }

  @Test
  public void testPartition_Monthly() {
    testPartition("MONTH");
  }

  @Test
  public void testPartition_Yearly() {
    testPartition("YEAR");
  }

  private void testPartition(String partitionType) {
    // partition write not supported in BQ Storage Write API
    assumeThat(writeMethod, equalTo(SparkBigQueryConfig.WriteMethod.INDIRECT));

    List<Data> data =
        Arrays.asList(
            new Data("a", Timestamp.valueOf("2020-01-01 01:01:01")),
            new Data("b", Timestamp.valueOf("2020-01-02 02:02:02")),
            new Data("c", Timestamp.valueOf("2020-01-03 03:03:03")));
    Dataset<Row> df = spark.createDataset(data, Encoders.bean(Data.class)).toDF();
    String table = testDataset.toString() + "." + testTable + "_" + partitionType;
    df.write()
        .format("bigquery")
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("partitionField", "ts")
        .option("partitionType", partitionType)
        .option("partitionRequireFilter", "true")
        .option("table", table)
        .option("writeMethod", writeMethod.toString())
        .save();

    Dataset<Row> readDF = spark.read().format("bigquery").load(table);
    assertThat(readDF.count()).isEqualTo(3);
  }

  @Test
  public void testPartitionRange() {
    // partition write not supported in BQ Storage Write API
    assumeThat(writeMethod, equalTo(SparkBigQueryConfig.WriteMethod.INDIRECT));

    List<RangeData> data =
        Arrays.asList(new RangeData("a", 1L), new RangeData("b", 5L), new RangeData("c", 11L));
    Dataset<Row> df = spark.createDataset(data, Encoders.bean(RangeData.class)).toDF();
    String table = testDataset.toString() + "." + testTable + "_range";
    df.write()
        .format("bigquery")
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("partitionField", "rng")
        .option("partitionRangeStart", "1")
        .option("partitionRangeEnd", "21")
        .option("partitionRangeInterval", "2")
        .option("partitionRequireFilter", "true")
        .option("table", table)
        .option("writeMethod", writeMethod.toString())
        .save();

    Dataset<Row> readDF = spark.read().format("bigquery").load(table);
    assertThat(readDF.count()).isEqualTo(3);
    Table bqTable = bq.getTable(TableId.of(testDataset.toString(), testTable + "_range"));
    assertThat(bqTable).isNotNull();
    assertThat(bqTable.getRequirePartitionFilter()).isTrue();
    assertTrue(bqTable.getDefinition() instanceof StandardTableDefinition);
    StandardTableDefinition bqTableDef = bqTable.getDefinition();
    assertThat(bqTableDef.getRangePartitioning()).isNotNull();
    RangePartitioning.Range expectedRange =
        RangePartitioning.Range.newBuilder().setStart(1L).setEnd(21L).setInterval(2L).build();
    String expectedField = "rng";
    assertThat(bqTableDef.getRangePartitioning().getRange()).isEqualTo(expectedRange);
    assertThat(bqTableDef.getRangePartitioning().getField()).isEqualTo(expectedField);
  }

  @Test
  public void testCacheDataFrameInDataSource() {
    // It takes some time for the data to be available for read via the Storage Read API, after it
    // has been written
    // using the Storage Write API hence this test becomes flaky!
    // Thus ignoring this for V2
    assumeThat(writeMethod, equalTo(SparkBigQueryConfig.WriteMethod.INDIRECT));

    Dataset<Row> allTypesTable = readAllTypesTable();
    writeToBigQuery(allTypesTable, SaveMode.Overwrite, "avro", "False");

    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .option("readDataFormat", "arrow")
            .load()
            .cache();

    assertThat(df.head()).isEqualTo(allTypesTable.head());

    // read from cache
    assertThat(df.head()).isEqualTo(allTypesTable.head());
    assertThat(df.schema()).isEqualTo(allTypesTable.schema());
  }

  @Test
  public void testWriteJsonToANewTable() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create("{\"key\":\"foo\",\"value\":1}"),
                RowFactory.create("{\"key\":\"bar\",\"value\":2}")),
            structType(
                StructField.apply(
                    "jf",
                    DataTypes.StringType,
                    true,
                    Metadata.fromJson("{\"sqlType\":\"JSON\"}"))));
    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("intermediateFormat", "AVRO")
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("writeMethod", writeMethod.toString())
        .save();

    Table table = bq.getTable(TableId.of(testDataset.toString(), testTable));
    assertThat(table).isNotNull();
    Schema schema = table.getDefinition().getSchema();
    assertThat(schema).isNotNull();
    assertThat(schema.getFields()).hasSize(1);
    assertThat(schema.getFields().get(0).getType()).isEqualTo(LegacySQLTypeName.JSON);

    // validating by querying a sub-field of the json
    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("viewsEnabled", "true")
            .option("materializationDataset", testDataset.toString())
            .load(String.format("SELECT jf.value FROM `%s.%s`", testDataset.toString(), testTable));
    // collecting the data to validate its content
    List<String> result =
        resultDF.collectAsList().stream().map(row -> row.getString(0)).collect(Collectors.toList());
    assertThat(result).containsExactly("1", "2");
  }

  @Test
  public void testWriteJsonToAnExistingTable() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    Table table =
        bq.create(
            TableInfo.of(
                TableId.of(testDataset.toString(), testTable),
                StandardTableDefinition.of(Schema.of(Field.of("jf", LegacySQLTypeName.JSON)))));
    assertThat(table).isNotNull();
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create("{\"key\":\"foo\",\"value\":1}"),
                RowFactory.create("{\"key\":\"bar\",\"value\":2}")),
            structType(
                StructField.apply(
                    "jf",
                    DataTypes.StringType,
                    true,
                    Metadata.fromJson("{\"sqlType\":\"JSON\"}"))));
    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("intermediateFormat", "AVRO")
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("writeMethod", writeMethod.toString())
        .option("materializationDataset", testDataset.toString())
        .save();

    // validating by querying a sub-field of the json
    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("viewsEnabled", "true")
            .load(String.format("SELECT jf.value FROM `%s.%s`", testDataset.toString(), testTable));
    // collecting the data to validate its content
    List<String> result =
        resultDF.collectAsList().stream().map(row -> row.getString(0)).collect(Collectors.toList());
    assertThat(result).containsExactly("1", "2");
  }

  @Test
  public void testWriteMapToANewTable() throws Exception {
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(ImmutableMap.of("a", new Long(1), "b", new Long(2))),
                RowFactory.create(ImmutableMap.of("c", new Long(3)))),
            structType(
                StructField.apply(
                    "mf",
                    DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType),
                    false,
                    Metadata.empty())));
    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("intermediateFormat", "AVRO")
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("writeMethod", writeMethod.toString())
        .save();

    Table table = bq.getTable(TableId.of(testDataset.toString(), testTable));
    assertThat(table).isNotNull();
    Schema schema = table.getDefinition().getSchema();
    assertThat(schema).isNotNull();
    assertThat(schema.getFields()).hasSize(1);
    Field mapField = schema.getFields().get(0);
    assertThat(mapField.getType()).isEqualTo(LegacySQLTypeName.RECORD);
    assertThat(mapField.getMode()).isEqualTo(Mode.REPEATED);
    assertThat(mapField.getSubFields())
        .containsExactlyElementsIn(
            Arrays.asList(
                Field.newBuilder("key", LegacySQLTypeName.STRING).setMode(Mode.REQUIRED).build(),
                Field.newBuilder("value", LegacySQLTypeName.INTEGER)
                    .setMode(Mode.NULLABLE)
                    .build()));

    String sql =
        ("SELECT\n"
                + "  (SELECT COUNT(f.key) FROM TABLE, UNNEST(mf) AS f) AS total_keys,\n"
                + "  (SELECT COUNT(*) FROM TABLE) AS total_rows,\n"
                + "  (SELECT f.value FROM TABLE, UNNEST(mf) AS f WHERE f.key='b') AS b_value;")
            .replaceAll("TABLE", testDataset.toString() + "." + testTable);

    // validating by querying a sub-field of the json
    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("viewsEnabled", "true")
            .option("materializationDataset", testDataset.toString())
            .load(sql);
    // collecting the data to validate its content
    Row result = resultDF.head();
    assertThat(result.getLong(0)).isEqualTo(3L);
    assertThat(result.getLong(1)).isEqualTo(2L);
    assertThat(result.getLong(2)).isEqualTo(2L);
  }

  @Test
  public void testAllowFieldAddition() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    StructType initialSchema =
        structType(
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("ds", DataTypes.DateType, true, Metadata.empty()));
    List<Row> rows =
        Arrays.asList(
            RowFactory.create("val1", Date.valueOf("2023-04-13")),
            RowFactory.create("val2", Date.valueOf("2023-04-14")));
    Dataset<Row> initialDF = spark.createDataFrame(rows, initialSchema);
    // initial write
    initialDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Overwrite)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("intermediateFormat", "avro")
        .option("writeMethod", writeMethod.toString())
        .save();
    assertThat(testTableNumberOfRows()).isEqualTo(2);

    StructType finalSchema =
        structType(
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("ds", DataTypes.DateType, true, Metadata.empty()),
            StructField.apply("new_field", DataTypes.StringType, true, Metadata.empty()));
    List<Row> finalRows =
        Arrays.asList(RowFactory.create("val3", Date.valueOf("2023-04-15"), "newVal1"));
    Dataset<Row> finalDF = spark.createDataFrame(finalRows, finalSchema);
    finalDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("allowFieldAddition", "true")
        .option("allowFieldRelaxation", "true")
        .save();
    assertThat(testTableNumberOfRows()).isEqualTo(3);

    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    List<Row> result = resultDF.collectAsList();
    assertThat(result).hasSize(3);
    assertThat(result.stream().filter(row -> row.getString(2) == null).count()).isEqualTo(2);
    assertThat(
            result.stream()
                .filter(row -> row.getString(2) != null && row.getString(2).equals("newVal1"))
                .count())
        .isEqualTo(1);
  }

  @Test
  public void testWriteToCmekManagedTable() throws Exception {
    String destinationTableKmsKeyName =
        Preconditions.checkNotNull(
            System.getenv("BIGQUERY_KMS_KEY_NAME"),
            "Please set the BIGQUERY_KMS_KEY_NAME to point to a pre-generated and configured KMS key");
    Dataset<Row> df = initialData();
    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("table", fullTableName())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("destinationTableKmsKeyName", destinationTableKmsKeyName)
        .save();

    Table table =
        IntegrationTestUtils.getBigquery().getTable(TableId.of(testDataset.toString(), testTable));
    assertThat(table).isNotNull();
    assertThat(table.getEncryptionConfiguration()).isNotNull();
    assertThat(table.getEncryptionConfiguration().getKmsKeyName())
        .isEqualTo(destinationTableKmsKeyName);
  }

  @Test
  public void testWriteNumericsToWiderFields() throws Exception {
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (num NUMERIC(10,2), bignum BIGNUMERIC(20,15))",
            testDataset, testTable));
    Decimal num = Decimal.apply("12345.6");
    Decimal bignum = Decimal.apply("12345.12345");
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(num, bignum)),
            structType(
                StructField.apply("num", DataTypes.createDecimalType(6, 1), true, Metadata.empty()),
                StructField.apply(
                    "bignum", DataTypes.createDecimalType(10, 5), true, Metadata.empty())));
    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save();

    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    List<Row> result = resultDF.collectAsList();
    assertThat(result).hasSize(1);
    Row head = result.get(0);
    assertThat(head.getDecimal(head.fieldIndex("num"))).isEqualTo(new BigDecimal("12345.60"));
    assertThat(head.getDecimal(head.fieldIndex("bignum")))
        .isEqualTo(new BigDecimal("12345.123450000000000"));
  }

  private void testWriteStringToTimeField_internal(SaveMode saveMode) {
    // not supported for indirect writes
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (name STRING, wake_up_time TIME)", testDataset, testTable));
    String name = "abc";
    String wakeUpTime = "10:00:00";
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(name, wakeUpTime)),
            structType(
                StructField.apply("name", DataTypes.StringType, true, Metadata.empty()),
                StructField.apply("wake_up_time", DataTypes.StringType, true, Metadata.empty())));
    df.write()
        .format("bigquery")
        .mode(saveMode)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("writeMethod", writeMethod.toString())
        .save();

    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    List<Row> result = resultDF.collectAsList();
    assertThat(result).hasSize(1);
    Row head = result.get(0);
    assertThat(head.getString(head.fieldIndex("name"))).isEqualTo("abc");
    assertThat(head.getLong(head.fieldIndex("wake_up_time"))).isEqualTo(36000000000L);
  }

  @Test
  public void testWriteStringToTimeField_OverwriteSaveMode() {
    testWriteStringToTimeField_internal(SaveMode.Overwrite);
  }

  @Test
  public void testWriteStringToTimeField_AppendSaveMode() {
    testWriteStringToTimeField_internal(SaveMode.Append);
  }

  private void testWriteStringToDateTimeField_internal(SaveMode saveMode) {
    // not supported for indirect writes
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (name STRING, datetime1 DATETIME)", testDataset, testTable));
    String name = "abc";
    String dateTime1 = "0001-01-01T01:22:24.999888";
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(name, dateTime1)),
            structType(
                StructField.apply("name", DataTypes.StringType, true, Metadata.empty()),
                StructField.apply("datetime1", DataTypes.StringType, true, Metadata.empty())));
    df.write()
        .format("bigquery")
        .mode(saveMode)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("writeMethod", writeMethod.toString())
        .save();

    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    List<Row> result = resultDF.collectAsList();
    assertThat(result).hasSize(1);
    Row head = result.get(0);
    assertThat(head.getString(head.fieldIndex("name"))).isEqualTo("abc");
    if (timeStampNTZType.isPresent()) {
      // For Spark 3.4+, BQ's datetime is converted to Spark's TimestampNTZ i.e. java LocalDateTime
      LocalDateTime expected = LocalDateTime.of(1, 1, 1, 1, 22, 24).plus(999888, ChronoUnit.MICROS);
      assertThat(head.get(head.fieldIndex("datetime1"))).isEqualTo(expected);
    } else {
      assertThat(head.get(head.fieldIndex("datetime1"))).isEqualTo("0001-01-01T01:22:24.999888");
    }
  }

  @Test
  public void testWriteStringToDateTimeField_OverwriteSaveMode() {
    testWriteStringToDateTimeField_internal(SaveMode.Overwrite);
  }

  @Test
  public void testWriteStringToDateTimeField_AppendSaveMode() {
    testWriteStringToDateTimeField_internal(SaveMode.Append);
  }

  @Test
  public void testWriteToTimestampField() {
    // not supported for indirect writes
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    // The test changes the JVM's default time zone, which only applies to the executors when they
    // run in the same JVM as the driver.
    Assume.assumeTrue(spark.sparkContext().isLocal());
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (name STRING, timestamp1 TIMESTAMP)", testDataset, testTable));
    String name = "abc";
    // ensure timezone differences don't influence writes
    TimeZone.setDefault(TimeZone.getTimeZone("IST"));
    Timestamp timestamp1 = Timestamp.valueOf("1501-01-01 01:22:24.999888");
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(name, timestamp1)),
            structType(
                StructField.apply("name", DataTypes.StringType, true, Metadata.empty()),
                StructField.apply("timestamp1", DataTypes.TimestampType, true, Metadata.empty())));
    df.write()
        .format("bigquery")
        .mode("append")
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("writeMethod", writeMethod.toString())
        .save();
    // ensure timezone differences don't influence reads
    TimeZone.setDefault(TimeZone.getTimeZone("PST"));

    Dataset<Row> resultDF =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    List<Row> result = resultDF.collectAsList();
    assertThat(result).hasSize(1);
    Row head = result.get(0);
    assertThat(head.getString(head.fieldIndex("name"))).isEqualTo("abc");
    assertThat(head.get(head.fieldIndex("timestamp1"))).isEqualTo(timestamp1);
  }

  // Issue #1528: overwriting an existing table with a DataFrame whose columns are in a different
  // order than the table schema must map the values by column name, not by position.
  private void testOverwriteExistingTableWithDifferentColumnOrder_Internal(
      PartitionOverwriteMode partitionOverwriteMode) throws InterruptedException {
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (a STRING, b STRING, c STRING) "
                + "AS SELECT 'old_a' AS a, 'old_b' AS b, 'old_c' AS c",
            testDataset, testTable));

    // Same column names and types as the table, but in the order (c, a, b)
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create("value_c", "value_a", "value_b")),
            structType(
                StructField.apply("c", DataTypes.StringType, true, Metadata.empty()),
                StructField.apply("a", DataTypes.StringType, true, Metadata.empty()),
                StructField.apply("b", DataTypes.StringType, true, Metadata.empty())));

    df.write()
        .format("bigquery")
        .mode(SaveMode.Overwrite)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("writeMethod", writeMethod.toString())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("spark.sql.sources.partitionOverwriteMode", partitionOverwriteMode.toString())
        .save();

    TableResult result =
        bq.query(
            QueryJobConfiguration.of(
                String.format("SELECT a, b, c FROM `%s.%s`", testDataset, testTable)));
    List<FieldValueList> rows = Streams.stream(result.iterateAll()).collect(Collectors.toList());
    assertThat(rows).hasSize(1);
    FieldValueList row = rows.get(0);
    assertThat(row.get("a").getStringValue()).isEqualTo("value_a");
    assertThat(row.get("b").getStringValue()).isEqualTo("value_b");
    assertThat(row.get("c").getStringValue()).isEqualTo("value_c");
  }

  @Test
  public void testOverwriteExistingTableWithDifferentColumnOrder_StaticOverwriteMode()
      throws InterruptedException {
    testOverwriteExistingTableWithDifferentColumnOrder_Internal(PartitionOverwriteMode.STATIC);
  }

  @Test
  public void testOverwriteExistingTableWithDifferentColumnOrder_DynamicOverwriteMode()
      throws InterruptedException {
    testOverwriteExistingTableWithDifferentColumnOrder_Internal(PartitionOverwriteMode.DYNAMIC);
  }

  protected Dataset<Row> writeAndLoadDatasetOverwriteDynamicPartition(
      Dataset<Row> df, boolean isPartitioned) {
    return writeAndLoadDatasetOverwriteDynamicPartition(df, isPartitioned, Collections.emptyMap());
  }

  protected Dataset<Row> writeAndLoadDatasetOverwriteDynamicPartition(
      Dataset<Row> df, boolean isPartitioned, Map<String, String> writeOptions) {
    DataFrameWriter<Row> writer =
        df.write()
            .format("bigquery")
            .mode(SaveMode.Overwrite)
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .option("writeMethod", writeMethod.toString())
            .option(
                "spark.sql.sources.partitionOverwriteMode",
                PartitionOverwriteMode.DYNAMIC.toString())
            .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET);
    writeOptions.forEach(writer::option);
    writer.save();

    if (isPartitioned) {
      IntegrationTestUtils.runQuery(
          String.format(
              "ALTER TABLE %s.%s SET OPTIONS (require_partition_filter = false)",
              testDataset, testTable));
    }

    return spark
        .read()
        .format("bigquery")
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .load();
  }

  @Test
  public void testOverwriteDynamicPartition_partitionTimestampByHour() {
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s TIMESTAMP) "
                + "PARTITION BY timestamp_trunc(order_date_time, HOUR) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, TIMESTAMP '2023-09-28 1:00:00 UTC'), "
                + "(2, TIMESTAMP '2023-09-28 10:00:00 UTC'), (3, TIMESTAMP '2023-09-28 10:30:00 UTC')]) ",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-09-28 10:15:00")),
                RowFactory.create(20, Timestamp.valueOf("2023-09-30 12:00:00"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getTimestamp(row1.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-28 1:00:00"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getTimestamp(row2.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-28 10:15:00"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getTimestamp(row3.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-30 12:00:00"));
  }

  @Test
  public void testOverwriteDynamicPartition_partitionTimestampByHourWithLayoutOptions() {
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s TIMESTAMP) "
                + "PARTITION BY timestamp_trunc(order_date_time, HOUR) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, TIMESTAMP '2023-09-28 1:00:00 UTC'), "
                + "(2, TIMESTAMP '2023-09-28 10:00:00 UTC'), (3, TIMESTAMP '2023-09-28 10:30:00 UTC')]) ",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-09-28 10:15:00")),
                RowFactory.create(20, Timestamp.valueOf("2023-09-30 12:00:00"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty())));

    Dataset<Row> result =
        writeAndLoadDatasetOverwriteDynamicPartition(
            df,
            true,
            ImmutableMap.of(
                "partitionField",
                orderDateTime,
                "partitionType",
                TimePartitioning.Type.HOUR.toString(),
                "partitionRequireFilter",
                "true"));
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getTimestamp(row1.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-28 1:00:00"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getTimestamp(row2.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-28 10:15:00"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getTimestamp(row3.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-30 12:00:00"));
  }

  @Test
  public void testOverwriteDynamicPartition_createIfNeededRepeatedIndirectWrite() {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    StructType schema =
        structType(
            StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
            StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty()));

    Map<String, String> writeOptions =
        ImmutableMap.of(
            "createDisposition",
            "CREATE_IF_NEEDED",
            "partitionField",
            orderDateTime,
            "partitionType",
            TimePartitioning.Type.DAY.toString(),
            "partitionRequireFilter",
            "true");

    Dataset<Row> firstDf =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(1, Timestamp.valueOf("2023-09-28 01:00:00")),
                RowFactory.create(2, Timestamp.valueOf("2023-09-29 10:00:00")),
                RowFactory.create(3, Timestamp.valueOf("2023-09-29 17:00:00"))),
            schema);
    DataFrameWriter<Row> firstWriter =
        firstDf
            .write()
            .format("bigquery")
            .mode(SaveMode.Overwrite)
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .option("writeMethod", writeMethod.toString())
            .option(
                "spark.sql.sources.partitionOverwriteMode",
                PartitionOverwriteMode.DYNAMIC.toString())
            .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET);
    writeOptions.forEach(firstWriter::option);
    firstWriter.save();

    Dataset<Row> secondDf =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-09-29 02:00:00")),
                RowFactory.create(20, Timestamp.valueOf("2023-09-30 12:00:00"))),
            schema);
    Dataset<Row> result =
        writeAndLoadDatasetOverwriteDynamicPartition(secondDf, true, writeOptions);

    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    assertThat(rows.get(0).getLong(rows.get(0).fieldIndex(orderId))).isEqualTo(1);
    assertThat(rows.get(0).getTimestamp(rows.get(0).fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-28 01:00:00"));
    assertThat(rows.get(1).getLong(rows.get(1).fieldIndex(orderId))).isEqualTo(10);
    assertThat(rows.get(1).getTimestamp(rows.get(1).fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-29 02:00:00"));
    assertThat(rows.get(2).getLong(rows.get(2).fieldIndex(orderId))).isEqualTo(20);
    assertThat(rows.get(2).getTimestamp(rows.get(2).fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-30 12:00:00"));
  }

  @Test
  public void testOverwriteDynamicPartition_mismatchedPartitionTypeFailsAndPreservesRows() {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s TIMESTAMP) "
                + "PARTITION BY DATE(order_date_time) "
                + "AS SELECT * FROM UNNEST([(1, TIMESTAMP '2023-09-28 1:00:00 UTC'), "
                + "(2, TIMESTAMP '2023-09-29 10:00:00 UTC'), (3, TIMESTAMP '2023-09-29 17:00:00 UTC')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-09-29 02:00:00")),
                RowFactory.create(20, Timestamp.valueOf("2023-09-30 12:00:00"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty())));

    assertThrows(
        Exception.class,
        () ->
            writeAndLoadDatasetOverwriteDynamicPartition(
                df,
                false,
                ImmutableMap.of(
                    "partitionField",
                    orderDateTime,
                    "partitionType",
                    TimePartitioning.Type.HOUR.toString())));

    Dataset<Row> existing =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    List<Row> rows = existing.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));
    assertThat(rows).hasSize(3);
    assertThat(rows.get(0).getLong(rows.get(0).fieldIndex(orderId))).isEqualTo(1);
    assertThat(rows.get(1).getLong(rows.get(1).fieldIndex(orderId))).isEqualTo(2);
    assertThat(rows.get(2).getLong(rows.get(2).fieldIndex(orderId))).isEqualTo(3);
  }

  @Test
  public void testOverwriteDynamicPartition_partitionTimestampByDay() {
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s TIMESTAMP) "
                + "PARTITION BY DATE(order_date_time) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, TIMESTAMP '2023-09-28 1:00:00 UTC'), "
                + "(2, TIMESTAMP '2023-09-29 10:00:00 UTC'), (3, TIMESTAMP '2023-09-29 17:00:00 UTC')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-09-29 2:00:00")),
                RowFactory.create(20, Timestamp.valueOf("2023-09-30 12:00:00"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getTimestamp(row1.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-28 1:00:00"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getTimestamp(row2.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-29 2:00:00"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getTimestamp(row3.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-30 12:00:00"));
  }

  @Test
  public void testOverwriteDynamicPartition_partitionTimestampByMonth() {
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s TIMESTAMP) "
                + "PARTITION BY timestamp_trunc(order_date_time, MONTH) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, TIMESTAMP '2023-09-28 1:00:00 UTC'), "
                + "(2, TIMESTAMP '2023-10-20 10:00:00 UTC'), (3, TIMESTAMP '2023-10-25 12:00:00 UTC')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-10-29 2:00:00")),
                RowFactory.create(20, Timestamp.valueOf("2023-11-30 12:00:00"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getTimestamp(row1.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-28 1:00:00"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getTimestamp(row2.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-10-29 2:00:00"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getTimestamp(row3.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-11-30 12:00:00"));
  }

  @Test
  public void testOverwriteDynamicPartition_partitionTimestampByYear() {
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s TIMESTAMP) "
                + "PARTITION BY timestamp_trunc(order_date_time, YEAR) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, TIMESTAMP '2022-09-28 1:00:00 UTC'), "
                + "(2, TIMESTAMP '2023-10-20 10:00:00 UTC'), (2, TIMESTAMP '2023-10-25 12:00:00 UTC')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-10-29 2:00:00")),
                RowFactory.create(20, Timestamp.valueOf("2024-11-30 12:00:00"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getTimestamp(row1.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2022-09-28 1:00:00"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getTimestamp(row2.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-10-29 2:00:00"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getTimestamp(row3.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2024-11-30 12:00:00"));
  }

  @Test
  public void testOverwriteDynamicPartition_partitionDateByDay() {
    String orderId = "order_id";
    String orderDate = "order_date";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATE) "
                + "PARTITION BY order_date OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, DATE('2023-09-28')), (2, DATE('2023-09-29'))])",
            testDataset, testTable, orderId, orderDate));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Date.valueOf("2023-09-29")),
                RowFactory.create(20, Date.valueOf("2023-09-30"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDate, DataTypes.DateType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getDate(row1.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2023-09-28"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getDate(row2.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2023-09-29"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getDate(row3.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2023-09-30"));
  }

  @Test
  public void testOverwriteDynamicPartition_partitionDateByMonth() {
    String orderId = "order_id";
    String orderDate = "order_date";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATE) "
                + "PARTITION BY DATE_TRUNC(order_date, MONTH) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, DATE('2023-09-28')), "
                + "(2, DATE('2023-10-29')), (2, DATE('2023-10-28'))])",
            testDataset, testTable, orderId, orderDate));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Date.valueOf("2023-10-20")),
                RowFactory.create(20, Date.valueOf("2023-11-30"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDate, DataTypes.DateType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getDate(row1.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2023-09-28"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getDate(row2.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2023-10-20"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getDate(row3.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2023-11-30"));
  }

  @Test
  public void testOverwriteDynamicPartition_partitionDateByYear() {
    String orderId = "order_id";
    String orderDate = "order_date";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATE) "
                + "PARTITION BY DATE_TRUNC(order_date, YEAR) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, DATE('2022-09-28')), "
                + "(2, DATE('2023-10-29')), (2, DATE('2023-11-28'))])",
            testDataset, testTable, orderId, orderDate));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Date.valueOf("2023-10-20")),
                RowFactory.create(20, Date.valueOf("2024-11-30"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDate, DataTypes.DateType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.getDate(row1.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2022-09-28"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.getDate(row2.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2023-10-20"));

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.getDate(row3.fieldIndex(orderDate))).isEqualTo(Date.valueOf("2024-11-30"));
  }

  @Test
  public void testOverwriteDynamicPartition_partitionDateTimeByHour() {
    assumeThat(timeStampNTZType.isPresent(), is(true));
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATETIME) "
                + "PARTITION BY timestamp_trunc(order_date_time, HOUR) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, DATETIME '2023-09-28 1:00:00'), "
                + "(2, DATETIME '2023-09-28 10:00:00'), (3, DATETIME '2023-09-28 10:30:00')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, LocalDateTime.of(2023, 9, 28, 10, 15, 0)),
                RowFactory.create(20, LocalDateTime.of(2023, 9, 30, 12, 0, 0))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, timeStampNTZType.get(), true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.get(row1.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-09-28T01:00");

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.get(row2.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-09-28T10:15");

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.get(row3.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-09-30T12:00");
  }

  @Test
  public void testOverwriteDynamicPartition_partitionDateTimeByDay() {
    assumeThat(timeStampNTZType.isPresent(), is(true));
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATETIME) "
                + "PARTITION BY timestamp_trunc(order_date_time, DAY) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, DATETIME '2023-09-28 1:00:00'), "
                + "(2, DATETIME '2023-09-29 10:00:00'), (3, DATETIME '2023-09-29 17:30:00')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, LocalDateTime.of(2023, 9, 29, 10, 15, 0)),
                RowFactory.create(20, LocalDateTime.of(2023, 9, 30, 12, 0, 0))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, timeStampNTZType.get(), true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.get(row1.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-09-28T01:00");

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.get(row2.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-09-29T10:15");

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.get(row3.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-09-30T12:00");
  }

  @Test
  public void testOverwriteDynamicPartition_partitionDateTimeByMonth() {
    assumeThat(timeStampNTZType.isPresent(), is(true));
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATETIME) "
                + "PARTITION BY timestamp_trunc(order_date_time, MONTH) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, DATETIME '2023-09-28 1:00:00'), "
                + "(2, DATETIME '2023-10-29 10:00:00'), (3, DATETIME '2023-10-29 17:30:00')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, LocalDateTime.of(2023, 10, 20, 10, 15, 0)),
                RowFactory.create(20, LocalDateTime.of(2023, 11, 30, 12, 0, 0))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, timeStampNTZType.get(), true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.get(row1.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-09-28T01:00");

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.get(row2.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-10-20T10:15");

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.get(row3.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-11-30T12:00");
  }

  @Test
  public void testOverwriteDynamicPartition_partitionDateTimeByYear() {
    assumeThat(timeStampNTZType.isPresent(), is(true));
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATETIME) "
                + "PARTITION BY timestamp_trunc(order_date_time, YEAR) OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, DATETIME '2022-09-28 1:00:00'), "
                + "(2, DATETIME '2023-10-29 10:00:00'), (3, DATETIME '2023-11-29 17:30:00')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, LocalDateTime.of(2023, 10, 20, 10, 15, 0)),
                RowFactory.create(20, LocalDateTime.of(2024, 11, 30, 12, 0, 0))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, timeStampNTZType.get(), true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(1);
    assertThat(row1.get(row1.fieldIndex(orderDateTime)).toString()).isEqualTo("2022-09-28T01:00");

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row2.get(row2.fieldIndex(orderDateTime)).toString()).isEqualTo("2023-10-20T10:15");

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row3.get(row3.fieldIndex(orderDateTime)).toString()).isEqualTo("2024-11-30T12:00");
  }

  @Test
  public void testOverwriteDynamicPartition_noTimePartitioning() {
    String orderId = "order_id";
    String orderDateTime = "order_date_time";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s TIMESTAMP) "
                + "AS SELECT * FROM UNNEST([(1, TIMESTAMP '2023-09-28 1:00:00 UTC'), "
                + "(2, TIMESTAMP '2023-09-29 10:00:00 UTC'), (3, TIMESTAMP '2023-09-29 17:00:00 UTC')])",
            testDataset, testTable, orderId, orderDateTime));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(10, Timestamp.valueOf("2023-09-29 2:00:00")),
                RowFactory.create(20, Timestamp.valueOf("2023-09-30 12:00:00"))),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderDateTime, DataTypes.TimestampType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, false);
    assertThat(result.count()).isEqualTo(2);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(10);
    assertThat(row1.getTimestamp(row1.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-29 2:00:00"));

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row2.getTimestamp(row2.fieldIndex(orderDateTime)))
        .isEqualTo(Timestamp.valueOf("2023-09-30 12:00:00"));
  }

  @Test
  public void testOverwriteDynamicPartition_rangePartitioned() {
    String orderId = "order_id";
    String orderCount = "order_count";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s INTEGER) "
                + "PARTITION BY RANGE_BUCKET(order_id, GENERATE_ARRAY(1, 100, 10)) OPTIONS (require_partition_filter = true)"
                + "AS SELECT * FROM UNNEST([(1, 1000), "
                + "(8, 1005), ( 21, 1010), (83, 1020)])",
            testDataset, testTable, orderId, orderCount));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(4, 2000),
                RowFactory.create(20, 2050),
                RowFactory.create(85, 3000),
                RowFactory.create(90, 3050)),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderCount, DataTypes.IntegerType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(5);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);
    Row row4 = rows.get(3);
    Row row5 = rows.get(4);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(4);
    assertThat(row1.getLong(row1.fieldIndex(orderCount))).isEqualTo(2000);

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row2.getLong(row2.fieldIndex(orderCount))).isEqualTo(2050);

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(21);
    assertThat(row3.getLong(row3.fieldIndex(orderCount))).isEqualTo(1010);

    assertThat(row4.getLong(row4.fieldIndex(orderId))).isEqualTo(85);
    assertThat(row4.getLong(row4.fieldIndex(orderCount))).isEqualTo(3000);

    assertThat(row5.getLong(row5.fieldIndex(orderId))).isEqualTo(90);
    assertThat(row5.getLong(row5.fieldIndex(orderCount))).isEqualTo(3050);
  }

  @Test
  public void testOverwriteDynamicPartition_rangePartitionedWithLayoutOptions() {
    String orderId = "order_id";
    String orderCount = "order_count";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s INTEGER) "
                + "PARTITION BY RANGE_BUCKET(order_id, GENERATE_ARRAY(1, 100, 10)) "
                + "CLUSTER BY order_count OPTIONS (require_partition_filter = true) "
                + "AS SELECT * FROM UNNEST([(1, 1000), "
                + "(8, 1005), ( 21, 1010), (83, 1020)])",
            testDataset, testTable, orderId, orderCount));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create(4, 2000),
                RowFactory.create(20, 2050),
                RowFactory.create(85, 3000),
                RowFactory.create(90, 3050)),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderCount, DataTypes.IntegerType, true, Metadata.empty())));

    Dataset<Row> result =
        writeAndLoadDatasetOverwriteDynamicPartition(
            df,
            true,
            ImmutableMap.<String, String>builder()
                .put("partitionField", orderId)
                .put("partitionRangeStart", "1")
                .put("partitionRangeEnd", "100")
                .put("partitionRangeInterval", "10")
                .put("partitionRequireFilter", "true")
                .put("clusteredFields", orderCount)
                .build());
    assertThat(result.count()).isEqualTo(5);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);
    Row row4 = rows.get(3);
    Row row5 = rows.get(4);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(4);
    assertThat(row1.getLong(row1.fieldIndex(orderCount))).isEqualTo(2000);

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(20);
    assertThat(row2.getLong(row2.fieldIndex(orderCount))).isEqualTo(2050);

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(21);
    assertThat(row3.getLong(row3.fieldIndex(orderCount))).isEqualTo(1010);

    assertThat(row4.getLong(row4.fieldIndex(orderId))).isEqualTo(85);
    assertThat(row4.getLong(row4.fieldIndex(orderCount))).isEqualTo(3000);

    assertThat(row5.getLong(row5.fieldIndex(orderId))).isEqualTo(90);
    assertThat(row5.getLong(row5.fieldIndex(orderCount))).isEqualTo(3050);
  }

  @Test
  public void testOverwriteDynamicPartition_rangePartitionedOutsideRangeLessThanStart() {
    String orderId = "order_id";
    String orderCount = "order_count";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s INTEGER) "
                + "PARTITION BY RANGE_BUCKET(order_id, GENERATE_ARRAY(1, 100, 10)) OPTIONS (require_partition_filter = true)"
                + "AS SELECT * FROM UNNEST([(1, 1000), "
                + "(2, 1005), ( 150, 1010)])",
            testDataset, testTable, orderId, orderCount));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(4, 2000), RowFactory.create(-10, 2050)),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderCount, DataTypes.IntegerType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(2);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(-10);
    assertThat(row1.getLong(row1.fieldIndex(orderCount))).isEqualTo(2050);

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(4);
    assertThat(row2.getLong(row2.fieldIndex(orderCount))).isEqualTo(2000);
  }

  @Test
  public void testOverwriteDynamicPartition_rangePartitionedOutsideRangeGreaterThanEnd() {
    String orderId = "order_id";
    String orderCount = "order_count";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s INTEGER) "
                + "PARTITION BY RANGE_BUCKET(order_id, GENERATE_ARRAY(1, 100, 10)) OPTIONS (require_partition_filter = true)"
                + "AS SELECT * FROM UNNEST([(1, 1000), "
                + "(2, 1005), ( -1, 1010)])",
            testDataset, testTable, orderId, orderCount));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(4, 2000), RowFactory.create(105, 2050)),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderCount, DataTypes.IntegerType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(2);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(4);
    assertThat(row1.getLong(row1.fieldIndex(orderCount))).isEqualTo(2000);

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(105);
    assertThat(row2.getLong(row2.fieldIndex(orderCount))).isEqualTo(2050);
  }

  @Test
  public void testOverwriteDynamicPartition_rangePartitionedBoundaryCondition() {
    String orderId = "order_id";
    String orderCount = "order_count";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s INTEGER) "
                + "PARTITION BY RANGE_BUCKET(order_id, GENERATE_ARRAY(1, 100, 10)) OPTIONS (require_partition_filter = true)"
                + "AS SELECT * FROM UNNEST([(1, 1000), "
                + "(11, 1005), ( 100, 1010)])",
            testDataset, testTable, orderId, orderCount));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(-1, 2000), RowFactory.create(5, 2050)),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderCount, DataTypes.IntegerType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);
    List<Row> rows = result.collectAsList();
    rows.sort(Comparator.comparing(row -> row.getLong(row.fieldIndex(orderId))));

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.getLong(row1.fieldIndex(orderId))).isEqualTo(-1);
    assertThat(row1.getLong(row1.fieldIndex(orderCount))).isEqualTo(2000);

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(5);
    assertThat(row2.getLong(row2.fieldIndex(orderCount))).isEqualTo(2050);

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(11);
    assertThat(row3.getLong(row3.fieldIndex(orderCount))).isEqualTo(1005);
  }

  @Test
  public void testOverwriteDynamicPartition_rangePartitionedWithNulls() {
    String orderId = "order_id";
    String orderCount = "order_count";
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s INTEGER) "
                + "PARTITION BY RANGE_BUCKET(order_id, GENERATE_ARRAY(1, 100, 10)) OPTIONS (require_partition_filter = true)"
                + "AS SELECT * FROM UNNEST([(NULL, 1000), "
                + "(11, 1005)])",
            testDataset, testTable, orderId, orderCount));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create(null, 2000), RowFactory.create(5, 2050)),
            structType(
                StructField.apply(orderId, DataTypes.IntegerType, true, Metadata.empty()),
                StructField.apply(orderCount, DataTypes.IntegerType, true, Metadata.empty())));

    Dataset<Row> result = writeAndLoadDatasetOverwriteDynamicPartition(df, true);
    assertThat(result.count()).isEqualTo(3);

    List<Row> rows = result.collectAsList();

    Comparator<Row> rowComparator =
        Comparator.comparing(
            row -> {
              Object value = row.get(row.fieldIndex(orderId));
              if (value == null) {
                return Long.MIN_VALUE;
              }
              return (Long) value;
            });

    rows.sort(rowComparator);

    Row row1 = rows.get(0);
    Row row2 = rows.get(1);
    Row row3 = rows.get(2);

    assertThat(row1.get(row1.fieldIndex(orderId))).isNull();
    assertThat(row1.getLong(row1.fieldIndex(orderCount))).isEqualTo(2000);

    assertThat(row2.getLong(row2.fieldIndex(orderId))).isEqualTo(5);
    assertThat(row2.getLong(row2.fieldIndex(orderCount))).isEqualTo(2050);

    assertThat(row3.getLong(row3.fieldIndex(orderId))).isEqualTo(11);
    assertThat(row3.getLong(row3.fieldIndex(orderCount))).isEqualTo(1005);
  }

  public void testWriteSchemaSubset() throws Exception {
    StructType initialSchema =
        structType(
            StructField.apply("key", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("ds", DataTypes.DateType, true, Metadata.empty()));
    List<Row> rows =
        Arrays.asList(
            RowFactory.create("key1", "val1", Date.valueOf("2023-04-13")),
            RowFactory.create("key2", "val2", Date.valueOf("2023-04-14")));
    Dataset<Row> initialDF = spark.createDataFrame(rows, initialSchema);
    // initial write
    initialDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save();
    assertThat(testTableNumberOfRows()).isEqualTo(2);

    StructType finalSchema =
        structType(
            StructField.apply("key", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()));
    List<Row> finalRows = Arrays.asList(RowFactory.create("key3", "val3"));
    Dataset<Row> finalDF = spark.createDataFrame(finalRows, finalSchema);
    finalDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save();
    assertThat(testTableNumberOfRows()).isEqualTo(3);
  }

  @Test
  public void allowFieldAdditionWithNestedColumns() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    StructType initialSchema =
        structType(
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("ds", DataTypes.DateType, true, Metadata.empty()));
    List<Row> rows =
        Arrays.asList(
            RowFactory.create("val1", Date.valueOf("2023-04-13")),
            RowFactory.create("val2", Date.valueOf("2023-04-14")));
    Dataset<Row> initialDF = spark.createDataFrame(rows, initialSchema);
    // initial write
    initialDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Overwrite)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .save();
    assertThat(testTableNumberOfRows()).isEqualTo(2);

    StructType nestedSchema =
        structType(
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("ds", DataTypes.DateType, true, Metadata.empty()),
            StructField.apply(
                "nested_col",
                structType(
                    StructField.apply("sub_field1", DataTypes.StringType, true, Metadata.empty()),
                    StructField.apply("sub_field2", DataTypes.StringType, true, Metadata.empty())),
                true,
                Metadata.empty()));
    List<Row> nestedData =
        Arrays.asList(
            RowFactory.create(
                "val5", Date.valueOf("2023-04-15"), RowFactory.create("str1", "str2")),
            RowFactory.create(
                "val6", Date.valueOf("2023-04-16"), RowFactory.create("str1", "str2")));
    Dataset<Row> nestedDF = spark.createDataFrame(nestedData, nestedSchema);

    nestedDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("allowFieldAddition", "true")
        .option("allowFieldRelaxation", "true")
        .save();

    TableResult tableResult =
        IntegrationTestUtils.runQuery(
            String.format("SELECT * FROM `%s.%s`", testDataset.testDataset, testTable));
    assertThat(tableResult.getTotalRows()).isEqualTo(4);
    FieldValue expectedRecord =
        FieldValue.of(
            FieldValue.Attribute.RECORD,
            FieldValueList.of(
                Arrays.asList(
                    FieldValue.of(FieldValue.Attribute.PRIMITIVE, "str1", false),
                    FieldValue.of(FieldValue.Attribute.PRIMITIVE, "str2", false))),
            false);
    List<FieldValue> nestedColList =
        Streams.stream(tableResult.getValues())
            .map(row -> row.get("nested_col"))
            .collect(Collectors.toList());
    assertThat(nestedColList.stream().filter(FieldValue::isNull).count()).isEqualTo(2);
    assertThat(nestedColList.stream().filter(not(FieldValue::isNull)).collect(Collectors.toList()))
        .containsExactly(expectedRecord, expectedRecord);
  }

  @Test
  public void allowFieldAdditionIntoNestedColumns() throws Exception {

    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    StructType initialSchema =
        structType(
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("ds", DataTypes.DateType, true, Metadata.empty()),
            StructField.apply(
                "nested_col",
                structType(
                    StructField.apply("sub_field1", DataTypes.StringType, true, Metadata.empty()),
                    StructField.apply("sub_field2", DataTypes.StringType, true, Metadata.empty())),
                true,
                Metadata.empty()));
    List<Row> initialData =
        Arrays.asList(
            RowFactory.create(
                "val5", Date.valueOf("2023-04-15"), RowFactory.create("str1", "str2")),
            RowFactory.create(
                "val6", Date.valueOf("2023-04-16"), RowFactory.create("str1", "str2")));
    Dataset<Row> initialDF = spark.createDataFrame(initialData, initialSchema);

    initialDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("allowFieldAddition", "true")
        .option("allowFieldRelaxation", "true")
        .save();
    assertThat(testTableNumberOfRows()).isEqualTo(2);

    StructType finalSchema =
        structType(
            StructField.apply("value", DataTypes.StringType, true, Metadata.empty()),
            StructField.apply("ds", DataTypes.DateType, true, Metadata.empty()),
            StructField.apply(
                "nested_col",
                structType(
                    StructField.apply("sub_field1", DataTypes.StringType, true, Metadata.empty()),
                    StructField.apply("sub_field2", DataTypes.StringType, true, Metadata.empty()),
                    StructField.apply("sub_field3", DataTypes.StringType, true, Metadata.empty())),
                true,
                Metadata.empty()));
    List<Row> finalData =
        Arrays.asList(
            RowFactory.create(
                "val5", Date.valueOf("2023-04-15"), RowFactory.create("str1", "str2", "str3")),
            RowFactory.create(
                "val6", Date.valueOf("2023-04-16"), RowFactory.create("str1", "str2", "str3")));
    Dataset<Row> finalDF = spark.createDataFrame(finalData, finalSchema);

    finalDF
        .write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("writeMethod", writeMethod.toString())
        .option("allowFieldAddition", "true")
        .option("allowFieldRelaxation", "true")
        .save();

    TableResult tableResult =
        IntegrationTestUtils.runQuery(
            String.format("SELECT * FROM `%s.%s`", testDataset.testDataset, testTable));
    assertThat(tableResult.getTotalRows()).isEqualTo(4);
    List<FieldValue> nestedColList =
        Streams.stream(tableResult.getValues())
            .map(row -> row.get("nested_col"))
            .collect(Collectors.toList());
    assertThat(nestedColList.stream().filter(this::hasTwoValues).count()).isEqualTo(2);
    assertThat(nestedColList.stream().filter(this::hasThreeValues).count()).isEqualTo(2);
  }

  private boolean hasTwoValues(FieldValue record) {
    FieldValueList values = record.getRecordValue();
    return !values.get(0).isNull() && !values.get(1).isNull() && values.get(2).isNull();
  }

  private boolean hasThreeValues(FieldValue record) {
    FieldValueList values = record.getRecordValue();
    return !values.get(0).isNull() && !values.get(1).isNull() && !values.get(2).isNull();
  }

  @Test
  public void testWriteSparkMlTypes() {
    // Spark ML types have issues on Spark 2.4
    String sparkVersion = package$.MODULE$.SPARK_VERSION();
    Assume.assumeThat(sparkVersion, CoreMatchers.startsWith("3."));

    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(
                RowFactory.create("1", "20230515", 12345, 5678, 1234.12345),
                RowFactory.create("2", "20230515", 14789, 25836, 1234.12345),
                RowFactory.create("3", "20230515", 54321, 98765, 1234.12345)),
            new StructType(
                new StructField[] {
                  StructField.apply("Seqno", DataTypes.StringType, true, Metadata.empty()),
                  StructField.apply("date1", DataTypes.StringType, true, Metadata.empty()),
                  StructField.apply("num1", DataTypes.IntegerType, true, Metadata.empty()),
                  StructField.apply("num2", DataTypes.IntegerType, true, Metadata.empty()),
                  StructField.apply("amt1", DataTypes.DoubleType, true, Metadata.empty())
                }));

    List<Transformer> stages = new ArrayList<>();

    VectorAssembler va = new VectorAssembler();
    va.setInputCols(new String[] {"num1", "num2"});
    va.setOutputCol("features_vector");
    df = va.transform(df);
    stages.add(va);

    MinMaxScaler minMaxScaler = new MinMaxScaler();
    minMaxScaler.setInputCol("features_vector");
    minMaxScaler.setOutputCol("features");
    MinMaxScalerModel minMaxScalerModel = minMaxScaler.fit(df);
    df = minMaxScalerModel.transform(df);
    stages.add(minMaxScalerModel);

    PipelineModel pipelineModel = new PipelineModel("pipeline", stages);
    df.show(false);
    df.write()
        .format("bigquery")
        .option("writeMethod", writeMethod.toString())
        .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
        .option("dataset", testDataset.toString())
        .option("table", testTable)
        .save();

    Dataset<Row> result =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();
    StructType resultSchema = result.schema();
    assertThat(resultSchema.apply("features").dataType()).isEqualTo(SQLDataTypes.VectorType());
    result.show(false);
    List<Row> values = result.collectAsList();
    assertThat(values).hasSize(3);
    Row row = values.get(0);
    assertThat(row.get(row.fieldIndex("features"))).isInstanceOf(Vector.class);
  }

  @Test
  public void testTimestampNTZDirectWriteToBigQuery() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));
    assumeThat(timeStampNTZType.isPresent(), is(true));
    LocalDateTime time = LocalDateTime.of(2023, 9, 1, 12, 23, 34, 268543 * 1000);
    List<Row> rows = Arrays.asList(RowFactory.create(time));
    Dataset<Row> df =
        spark.createDataFrame(
            rows,
            new StructType(
                new StructField[] {
                  StructField.apply("foo", timeStampNTZType.get(), true, Metadata.empty())
                }));
    String table = testDataset.toString() + "." + testTable;
    df.write()
        .format("bigquery")
        .mode(SaveMode.Overwrite)
        .option("table", table)
        .option("writeMethod", SparkBigQueryConfig.WriteMethod.DIRECT.toString())
        .save();
    BigQuery bigQuery = IntegrationTestUtils.getBigquery();
    TableResult result =
        bigQuery.query(
            QueryJobConfiguration.of(String.format("Select foo from %s", fullTableName())));
    assertThat(result.getSchema().getFields().get(0).getType())
        .isEqualTo(LegacySQLTypeName.DATETIME);
    assertThat(result.streamValues().findFirst().get().get(0).getValue())
        .isEqualTo("2023-09-01T12:23:34.268543");
  }

  @Test
  public void testTimestampNTZIndirectWriteToBigQueryAvroFormat() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    assumeThat(timeStampNTZType.isPresent(), is(true));
    LocalDateTime time = LocalDateTime.of(2023, 9, 1, 12, 23, 34, 268543 * 1000);
    TableResult result = insertAndGetTimestampNTZToBigQuery(time, "avro");
    assertThat(result.getSchema().getFields().get(0).getType())
        .isEqualTo(LegacySQLTypeName.DATETIME);
    assertThat(result.streamValues().findFirst().get().get(0).getValue())
        .isEqualTo("2023-09-01T12:23:34.268543");
  }

  @Test
  public void testTimestampNTZIndirectWriteToBigQueryParquetFormat() throws InterruptedException {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    assumeThat(timeStampNTZType.isPresent(), is(true));
    LocalDateTime time = LocalDateTime.of(2023, 9, 15, 12, 36, 34, 268543 * 1000);
    TableResult result = insertAndGetTimestampNTZToBigQuery(time, "parquet");
    assertThat(result.getSchema().getFields().get(0).getType())
        .isEqualTo(LegacySQLTypeName.DATETIME);
    assertThat(result.streamValues().findFirst().get().get(0).getValue())
        .isEqualTo("2023-09-15T12:36:34.268543");
  }

  @Test
  public void testTableDescriptionRemainsUnchanged() {
    IntegrationTestUtils.runQuery(
        String.format("CREATE TABLE `%s.%s` (name STRING, age INT64)", testDataset, testTable));
    String initialDescription = bq.getTable(testDataset.toString(), testTable).getDescription();
    Dataset<Row> df =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create("foo", 10), RowFactory.create("bar", 20)),
            new StructType().add("name", DataTypes.StringType).add("age", DataTypes.IntegerType));
    writeToBigQueryAvroFormat(df, SaveMode.Append, "True");
    assertThat(initialDescription)
        .isEqualTo(bq.getTable(testDataset.toString(), testTable).getDescription());
    Dataset<Row> readDF =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .load();

    assertThat(readDF.count()).isAtLeast(1);
    assertThat(initialDescription)
        .isEqualTo(bq.getTable(testDataset.toString(), testTable).getDescription());
  }

  @Test
  public void testCountAfterWrite() {
    IntegrationTestUtils.runQuery(
        String.format("CREATE TABLE `%s.%s` (name STRING, age INT64)", testDataset, testTable));
    Dataset<Row> read1Df = spark.read().format("bigquery").load(fullTableName());
    assertThat(read1Df.count()).isEqualTo(0L);

    Dataset<Row> dfToWrite =
        spark.createDataFrame(
            Arrays.asList(RowFactory.create("foo", 10), RowFactory.create("bar", 20)),
            new StructType().add("name", DataTypes.StringType).add("age", DataTypes.IntegerType));
    writeToBigQueryAvroFormat(dfToWrite, SaveMode.Append, "false");

    Dataset<Row> read2Df = spark.read().format("bigquery").load(fullTableName());
    assertThat(read2Df.count()).isEqualTo(2L);
  }

  private TableResult insertAndGetTimestampNTZToBigQuery(LocalDateTime time, String format)
      throws InterruptedException {
    Preconditions.checkArgument(timeStampNTZType.isPresent(), "timestampNTZType not present");
    List<Row> rows = Arrays.asList(RowFactory.create(time));
    Dataset<Row> df =
        spark.createDataFrame(
            rows,
            new StructType(
                new StructField[] {
                  StructField.apply("foo", timeStampNTZType.get(), true, Metadata.empty())
                }));
    writeToBigQuery(df, SaveMode.Overwrite, format);
    BigQuery bigQuery = IntegrationTestUtils.getBigquery();
    TableResult result =
        bigQuery.query(
            QueryJobConfiguration.of(String.format("Select foo from %s", fullTableName())));
    return result;
  }

  protected long numberOfRowsWith(String name) {
    try {
      return bq.query(
              QueryJobConfiguration.of(
                  String.format("select name from %s where name='%s'", fullTableName(), name)))
          .getTotalRows();
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  // =========================================================================
  // SCENARIO: Write every scalar type, nested in structs, arrays and maps
  // =========================================================================

  private static final int DATA_TYPES_NUM_ROWS = 10;

  @Test
  public void testWriteDataTypes() throws Exception {
    writeDataTypes(writeMethod == WriteMethod.INDIRECT ? Optional.of("avro") : Optional.empty());
  }

  @Test
  public void testWriteDataTypesWithParquet() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));
    writeDataTypes(Optional.of("parquet"));
  }

  // Writes values of every scalar type, nested in a struct, in arrays and in maps, to a table
  // created with DDL, then compares TO_JSON_STRING of each written row with the same row computed
  // in BigQuery SQL, so the check doesn't depend on the connector's read path.
  private void writeDataTypes(Optional<String> intermediateFormat) throws Exception {
    // Parquet can't hold JSON columns or maps.
    boolean writesJsonAndMaps = !intermediateFormat.equals(Optional.of("parquet"));
    // TIME columns are written from strings, which the direct write method supports for top-level
    // columns only (see testWriteStringToTimeField_*), so they're left out. DATETIME columns use
    // TIMESTAMP_NTZ, which Spark supports from 3.4.
    List<ScalarType> types =
        SCALAR_TYPES.stream()
            .filter(type -> !type.name.equals("time"))
            .filter(type -> timeStampNTZType.isPresent() || !type.name.equals("datetime"))
            .collect(Collectors.toList());
    // JSON values need the column metadata that marks a string as JSON, which nested values can't
    // carry.
    List<ScalarType> nestedTypes =
        types.stream().filter(type -> !type.name.equals("json")).collect(Collectors.toList());

    List<String> columns = new ArrayList<>();
    List<String> bigQueryValues = new ArrayList<>();
    List<String> sparkValues = new ArrayList<>();
    columns.add("id INT64");
    bigQueryValues.add("i AS id");
    sparkValues.add("id");
    // Every third row has NULL scalars, a NULL struct (on a different row) and empty arrays and
    // maps.
    for (ScalarType type : types) {
      if (type.name.equals("json") && !writesJsonAndMaps) {
        continue;
      }
      columns.add(String.format("scalar_%s %s", type.name, type.bigQueryType));
      bigQueryValues.add(
          String.format(
              "IF(MOD(i, 3) = 0, NULL, %s) AS scalar_%s", type.bigQueryValue("i"), type.name));
      sparkValues.add(
          String.format(
              "IF(id %% 3 = 0, NULL, %s) AS scalar_%s", type.sparkValue("id"), type.name));
    }
    columns.add(
        nestedTypes.stream()
            .map(type -> String.format("f_%s %s", type.name, type.bigQueryType))
            .collect(Collectors.joining(", ", "struct_all STRUCT<", ">")));
    bigQueryValues.add(
        nestedTypes.stream()
            .map(type -> String.format("%s AS f_%s", type.bigQueryValue("i"), type.name))
            .collect(
                Collectors.joining(", ", "IF(MOD(i, 3) = 1, NULL, STRUCT(", ")) AS struct_all")));
    sparkValues.add(
        nestedTypes.stream()
            .map(type -> String.format("'f_%s', %s", type.name, type.sparkValue("id")))
            .collect(
                Collectors.joining(
                    ", ", "IF(id % 3 = 1, NULL, named_struct(", ")) AS struct_all")));
    for (ScalarType type : nestedTypes) {
      // ARRAY<INT64> and maps with INT64 values are written by other tests.
      if (type.name.equals("int64")) {
        continue;
      }
      columns.add(String.format("array_%s ARRAY<%s>", type.name, type.bigQueryType));
      bigQueryValues.add(
          String.format(
              "IF(MOD(i, 3) = 0, [], [%s, %s]) AS array_%s",
              type.bigQueryValue("i"), type.bigQueryValue("i + 1"), type.name));
      sparkValues.add(
          String.format(
              "filter(array(%s, %s), e -> id %% 3 != 0) AS array_%s",
              type.sparkValue("id"), type.sparkValue("id + 1"), type.name));
      // Maps with decimal values can't be converted to a BigQuery schema.
      if (!writesJsonAndMaps || type.name.equals("numeric") || type.name.equals("bignumeric")) {
        continue;
      }
      columns.add(
          String.format(
              "map_%s ARRAY<STRUCT<key STRING NOT NULL, value %s>>", type.name, type.bigQueryType));
      bigQueryValues.add(
          String.format(
              "IF(MOD(i, 3) = 0, [], [STRUCT('a' AS key, %s AS value), STRUCT('b', %s)]) AS map_%s",
              type.bigQueryValue("i"), type.bigQueryValue("i + 1"), type.name));
      sparkValues.add(
          String.format(
              "map_filter(map('a', %s, 'b', %s), (k, v) -> id %% 3 != 0) AS map_%s",
              type.sparkValue("id"), type.sparkValue("id + 1"), type.name));
    }
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s)", testDataset, testTable, String.join(", ", columns)));

    Dataset<Row> df =
        spark.range(DATA_TYPES_NUM_ROWS).selectExpr(sparkValues.toArray(new String[0]));
    if (writesJsonAndMaps) {
      df =
          df.withColumn(
              "scalar_json",
              df.col("scalar_json").as("scalar_json", Metadata.fromJson("{\"sqlType\":\"JSON\"}")));
    }
    DataFrameWriter<Row> writer =
        df.write()
            .format("bigquery")
            .mode(SaveMode.Append)
            .option("dataset", testDataset.toString())
            .option("table", testTable)
            .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
            .option("writeMethod", writeMethod.toString());
    if (intermediateFormat.isPresent()) {
      writer = writer.option("intermediateFormat", intermediateFormat.get());
    }
    writer.save();

    List<String> written =
        jsonRows(
            String.format(
                "SELECT TO_JSON_STRING(t) FROM `%s.%s` t ORDER BY id", testDataset, testTable));
    List<String> expected =
        jsonRows(
            String.format(
                "SELECT TO_JSON_STRING(t) FROM (SELECT %s FROM UNNEST(GENERATE_ARRAY(0, %d)) AS i)"
                    + " t ORDER BY id",
                String.join(", ", bigQueryValues), DATA_TYPES_NUM_ROWS - 1));
    assertThat(written).containsExactlyElementsIn(expected).inOrder();
  }

  private static List<String> jsonRows(String query) {
    return StreamSupport.stream(
            IntegrationTestUtils.runQuery(query).iterateAll().spliterator(), false)
        .map(row -> row.get(0).getStringValue())
        .collect(Collectors.toList());
  }

  protected String fullTableName() {
    return testDataset.toString() + "." + testTable;
  }

  protected String fullTableNamePartitioned() {
    return fullTableName() + "_partitioned";
  }

  protected boolean additionalDataValuesExist() {
    return numberOfRowsWith("Xyz") == 1;
  }

  protected boolean initialDataValuesExist() {
    return numberOfRowsWith("Abc") == 1;
  }

  // the equivalent of Java 11 Predicate.not()
  static <T> Predicate<T> not(Predicate<T> predicate) {
    return predicate.negate();
  }

  @Test
  public void testCdcAppend() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));

    String destTableName = testDataset + "." + testTable;
    String ddl =
        String.format(
            "CREATE TABLE %s (id INT64, name STRING, PRIMARY KEY(id) NOT ENFORCED)", destTableName);
    IntegrationTestUtils.runQuery(ddl);

    // Using lowercase `_change_type` to test Phase 2 case-mapping under the hood
    StructType schema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("name", DataTypes.StringType)
            .add("_change_type", DataTypes.StringType);

    List<Row> rows =
        Arrays.asList(
            RowFactory.create(1L, "foo", "UPSERT"), RowFactory.create(2L, "bar", "UPSERT"));
    Dataset<Row> df = spark.createDataFrame(rows, schema);

    df.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("writeMethod", "direct")
        .option("writeAtLeastOnce", "true")
        .save(destTableName);

    int numOfRows = testTableNumberOfRows(testTable);
    assertThat(numOfRows).isEqualTo(2);

    // Send a DELETE for one of the rows
    List<Row> rows2 = Arrays.asList(RowFactory.create(1L, "foo", "DELETE"));
    Dataset<Row> df2 = spark.createDataFrame(rows2, schema);
    df2.write()
        .format("bigquery")
        .mode(SaveMode.Append)
        .option("writeMethod", "direct")
        .option("writeAtLeastOnce", "true")
        .save(destTableName);

    numOfRows = testTableNumberOfRows(testTable);
    assertThat(numOfRows).isEqualTo(1);
  }

  @Test
  public void testCdcFailsWhenIndirectWriteMethod() {
    assumeThat(writeMethod, equalTo(WriteMethod.INDIRECT));

    String destTableName = testDataset + "." + testTable;
    StructType schema =
        new StructType().add("id", DataTypes.LongType).add("_CHANGE_TYPE", DataTypes.StringType);
    Dataset<Row> df =
        spark.createDataFrame(Collections.singletonList(RowFactory.create(1L, "UPSERT")), schema);

    Exception e =
        assertThrows(
            Exception.class,
            () -> {
              df.write()
                  .format("bigquery")
                  .mode(SaveMode.Append)
                  .option("writeMethod", "indirect")
                  .option("temporaryGcsBucket", TestConstants.TEMPORARY_GCS_BUCKET)
                  .save(destTableName);
            });
    boolean found = false;
    Throwable t = e;
    while (t != null) {
      if (t instanceof IllegalArgumentException
          && t.getMessage()
              .contains(
                  "CDC is only supported when writeMethod is DIRECT and writeAtLeastOnce is true")) {
        found = true;
        break;
      }
      t = t.getCause();
    }
    assertThat(found).isTrue();
  }

  @Test
  public void testCdcFailsWhenDirectButNotAtLeastOnce() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));

    String destTableName = testDataset + "." + testTable;
    StructType schema =
        new StructType().add("id", DataTypes.LongType).add("_CHANGE_TYPE", DataTypes.StringType);
    Dataset<Row> df =
        spark.createDataFrame(Collections.singletonList(RowFactory.create(1L, "UPSERT")), schema);

    Exception e =
        assertThrows(
            Exception.class,
            () -> {
              df.write()
                  .format("bigquery")
                  .mode(SaveMode.Append)
                  .option("writeMethod", "direct")
                  .option("writeAtLeastOnce", "false")
                  .save(destTableName);
            });
    boolean found = false;
    Throwable t = e;
    while (t != null) {
      if (t instanceof IllegalArgumentException
          && t.getMessage()
              .contains(
                  "CDC is only supported when writeMethod is DIRECT and writeAtLeastOnce is true")) {
        found = true;
        break;
      }
      t = t.getCause();
    }
    assertThat(found).isTrue();
  }

  @Test
  public void testCdcFailsWhenTableDoesNotExist() {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));

    String destTableName = testDataset + "." + testTable;
    StructType schema =
        new StructType().add("id", DataTypes.LongType).add("_CHANGE_TYPE", DataTypes.StringType);
    Dataset<Row> df =
        spark.createDataFrame(Collections.singletonList(RowFactory.create(1L, "UPSERT")), schema);

    Exception e =
        assertThrows(
            Exception.class,
            () -> {
              df.write()
                  .format("bigquery")
                  .mode(SaveMode.Append)
                  .option("writeMethod", "direct")
                  .option("writeAtLeastOnce", "true")
                  .save(destTableName);
            });
    boolean found = false;
    Throwable t = e;
    while (t != null) {
      if (t instanceof IllegalArgumentException
          && t.getMessage().contains("CDC can only be written to an existing table")) {
        found = true;
        break;
      }
      t = t.getCause();
    }
    assertThat(found).isTrue();
  }

  @Test
  public void testCdcFailsWithPartitionDecorator() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));

    String baseTableName = testDataset + "." + testTable;
    String ddl =
        String.format(
            "CREATE TABLE %s (id INT64, name STRING, partition_date DATE, PRIMARY KEY(id) NOT ENFORCED) PARTITION BY partition_date",
            baseTableName);
    IntegrationTestUtils.runQuery(ddl);

    String destTableName = baseTableName + "$20230101";
    StructType schema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("name", DataTypes.StringType)
            .add("partition_date", DataTypes.DateType)
            .add("_CHANGE_TYPE", DataTypes.StringType);
    Dataset<Row> df =
        spark.createDataFrame(
            Collections.singletonList(
                RowFactory.create(1L, "foo", java.sql.Date.valueOf("2023-01-01"), "UPSERT")),
            schema);

    Exception e =
        assertThrows(
            Exception.class,
            () -> {
              df.write()
                  .format("bigquery")
                  .mode(SaveMode.Append)
                  .option("writeMethod", "direct")
                  .option("writeAtLeastOnce", "true")
                  .save(destTableName);
            });
    boolean found = false;
    Throwable t = e;
    while (t != null) {
      if (t instanceof IllegalArgumentException
          && t.getMessage()
              .contains(
                  "CDC cannot be used with a partition decorator ($). Write to the base table.")) {
        found = true;
        break;
      }
      t = t.getCause();
    }
    assertThat(found).isTrue();
  }

  @Test
  public void testCdcFailsWithInvalidChangeType() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));

    String destTableName = testDataset + "." + testTable;
    String ddl =
        String.format(
            "CREATE TABLE %s (id INT64, name STRING, PRIMARY KEY(id) NOT ENFORCED)", destTableName);
    IntegrationTestUtils.runQuery(ddl);

    StructType schema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("name", DataTypes.StringType)
            .add("_CHANGE_TYPE", DataTypes.StringType);
    Dataset<Row> df =
        spark.createDataFrame(
            Collections.singletonList(RowFactory.create(1L, "foo", "INSERT")), schema);

    Exception e =
        assertThrows(
            Exception.class,
            () -> {
              df.write()
                  .format("bigquery")
                  .mode(SaveMode.Append)
                  .option("writeMethod", "direct")
                  .option("writeAtLeastOnce", "true")
                  .save(destTableName);
            });

    boolean found = false;
    Throwable t = e;
    while (t != null) {
      if (t instanceof IllegalArgumentException
          && t.getMessage().contains("CDC _CHANGE_TYPE must be UPSERT or DELETE")) {
        found = true;
        break;
      }
      t = t.getCause();
    }
    assertThat(found).isTrue();
  }

  @Test
  public void testCdcFailsWithOverwrite() throws Exception {
    assumeThat(writeMethod, equalTo(WriteMethod.DIRECT));

    String destTableName = testDataset + "." + testTable;
    String ddl =
        String.format(
            "CREATE TABLE %s (id INT64, name STRING, PRIMARY KEY(id) NOT ENFORCED)", destTableName);
    IntegrationTestUtils.runQuery(ddl);

    StructType schema =
        new StructType().add("id", DataTypes.LongType).add("_CHANGE_TYPE", DataTypes.StringType);
    Dataset<Row> df =
        spark.createDataFrame(Collections.singletonList(RowFactory.create(1L, "UPSERT")), schema);

    Exception e =
        assertThrows(
            Exception.class,
            () -> {
              df.write()
                  .format("bigquery")
                  .mode(SaveMode.Overwrite)
                  .option("writeMethod", "direct")
                  .option("writeAtLeastOnce", "true")
                  .save(destTableName);
            });
    boolean found = false;
    Throwable t = e;
    while (t != null) {
      if (t instanceof IllegalArgumentException
          && t.getMessage().contains("CDC can only be used with SaveMode.Append")) {
        found = true;
        break;
      }
      t = t.getCause();
    }
    assertThat(found).isTrue();
  }
}
