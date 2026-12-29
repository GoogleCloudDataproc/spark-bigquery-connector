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

import static com.google.cloud.spark.bigquery.integration.TestConstants.ALL_TYPES_TABLE_SCHEMA;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;
import static org.junit.Assume.assumeTrue;

import com.google.api.gax.rpc.DeadlineExceededException;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.connector.common.integration.DefaultCredentialsDelegateAccessTokenProvider;
import com.google.cloud.spark.bigquery.acceptance.AcceptanceTestUtils;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanExecBase;
import org.apache.spark.sql.execution.metric.SQLMetric;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hamcrest.CoreMatchers;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import scala.Option;

public class ReadIntegrationTestBase extends SparkBigQueryIntegrationTestBaseV2 {

  protected SparkBigQueryIntegrationTestRunner testRunner =
      new InMemorySparkBigQueryIntegrationTestRunner();

  private static final TimeZone DEFAULT_TZ = TimeZone.getDefault();
  private static final Map<String, Collection<String>> FILTER_DATA =
      ImmutableMap.<String, Collection<String>>builder()
          .put("word_count == 4", ImmutableList.of("'A", "'But", "'Faith"))
          .put("word_count > 3", ImmutableList.of("'", "''Tis", "'A"))
          .put("word_count >= 2", ImmutableList.of("'", "''Lo", "''O"))
          .put("word_count < 3", ImmutableList.of("''All", "''Among", "''And"))
          .put("word_count <= 5", ImmutableList.of("'", "''All", "''Among"))
          .put("word_count in(8, 9)", ImmutableList.of("'", "'Faith", "'Tis"))
          .put("word_count is null", ImmutableList.of())
          .put("word_count is not null", ImmutableList.of("'", "''All", "''Among"))
          .put(
              "word_count == 4 and corpus == 'twelfthnight'",
              ImmutableList.of("'Thou", "'em", "Art"))
          .put(
              "word_count == 4 or corpus > 'twelfthnight'",
              ImmutableList.of("'", "''Tis", "''twas"))
          .put("not word_count in(8, 9)", ImmutableList.of("'", "''All", "''Among"))
          .put("corpus like 'king%'", ImmutableList.of("'", "'A", "'Affectionate"))
          .put("corpus like '%kinghenryiv'", ImmutableList.of("'", "'And", "'Anon"))
          .put("corpus like '%king%'", ImmutableList.of("'", "'A", "'Affectionate"))
          .build();
  protected final String PROJECT_ID =
      Preconditions.checkNotNull(
          System.getenv("GOOGLE_CLOUD_PROJECT"),
          "Please set the GOOGLE_CLOUD_PROJECT env variable in order to read views");

  private static final StructType SHAKESPEARE_TABLE_SCHEMA_WITH_METADATA_COMMENT =
      new StructType(
          Stream.of(TestConstants.SHAKESPEARE_TABLE_SCHEMA.fields())
              .map(
                  field -> {
                    Metadata metadata =
                        new MetadataBuilder()
                            .withMetadata(field.metadata())
                            .putString("comment", field.metadata().getString("description"))
                            .build();
                    return new StructField(
                        field.name(), field.dataType(), field.nullable(), metadata);
                  })
              .toArray(StructField[]::new));

  private static final String LARGE_TABLE = "bigquery-public-data.samples.natality";
  private static final String LARGE_TABLE_FIELD = "is_male";
  private static final long LARGE_TABLE_NUM_ROWS = 33271914L;
  private static final String ALL_TYPES_TABLE_NAME = "all_types";

  // Dynamic Partition Pruning test data: a fact table with DPP_NUM_FACT_ROWS rows spread evenly
  // over DPP_NUM_DATES dates, and a dimension table mapping each date to a year
  // (DPP_DATES_PER_YEAR dates per year). Filtering the dimension on one year selects
  // DPP_DATES_PER_YEAR dates.
  private static final Pattern CONNECTION_RESOURCE_NAME =
      Pattern.compile("projects/([^/]+)/locations/([^/]+)/connections/([^/]+)");
  private static final int DPP_NUM_DATES = 100;
  private static final int DPP_DATES_PER_YEAR = 10;
  private static final int DPP_NUM_FACT_ROWS = 1000;
  private static final int DPP_FILTERED_YEAR = 2003;
  private static final long DPP_AUTO_BROADCAST_THRESHOLD_BYTES = 10L * 1024 * 1024;
  private static final long DPP_EXPECTED_JOIN_ROWS =
      (long) DPP_NUM_FACT_ROWS / DPP_NUM_DATES * DPP_DATES_PER_YEAR;

  private enum TableKind {
    NATIVE,
    BIGLAKE_MANAGED
  }

  protected StructType allTypesTableSchema;

  protected final boolean userProvidedSchemaAllowed;
  protected Optional<DataType> timeStampNTZType = Optional.empty();

  protected List<String> gcsObjectsToClean = new ArrayList<>();

  BigQuery bigQuery = BigQueryOptions.getDefaultInstance().getService();

  public ReadIntegrationTestBase() {
    this(true, Optional.empty());
  }

  public ReadIntegrationTestBase(boolean userProvidedSchemaAllowed) {
    this(userProvidedSchemaAllowed, Optional.empty());
  }

  public ReadIntegrationTestBase(boolean userProvidedSchemaAllowed, DataType timestampNTZType) {
    this(userProvidedSchemaAllowed, Optional.of(timestampNTZType));
  }

  public ReadIntegrationTestBase(
      boolean userProvidedSchemaAllowed, Optional<DataType> timeStampNTZType) {
    super();
    this.userProvidedSchemaAllowed = userProvidedSchemaAllowed;
    this.timeStampNTZType = timeStampNTZType;
    intializeSchema(timeStampNTZType);
  }

  /**
   * Whether the connector under test implements Spark's {@code SupportsRuntimeFiltering}, which
   * Dynamic Partition Pruning uses. Subclasses for connectors that don't implement it (DataSource
   * V1, Spark 2.4 and Spark 3.1) override this to return false.
   */
  protected boolean supportsRuntimeFiltering() {
    return true;
  }

  private void intializeSchema(Optional<DataType> timeStampNTZType) {
    if (!timeStampNTZType.isPresent()) {
      allTypesTableSchema = ALL_TYPES_TABLE_SCHEMA;
      return;
    }
    allTypesTableSchema = new StructType();
    for (StructField field : ALL_TYPES_TABLE_SCHEMA.fields()) {
      DataType dateTimeType = field.name().equals("dt") ? timeStampNTZType.get() : field.dataType();
      allTypesTableSchema =
          allTypesTableSchema.add(field.name(), dateTimeType, field.nullable(), field.metadata());
    }
  }

  public static JsonObject convertSchemaToJsonObject(StructType schema) {
    return JsonParser.parseString(schema.json()).getAsJsonObject();
  }

  @Before
  public void clearGcsObjectsToCleanList() {
    gcsObjectsToClean.clear();
  }

  @After
  public void cleanGcsObjects() throws Exception {
    for (String object : gcsObjectsToClean) {
      AcceptanceTestUtils.deleteGcsDir(object);
    }
  }

  @After
  public void resetDefaultTimeZone() {
    TimeZone.setDefault(DEFAULT_TZ);
  }

  // =========================================================================
  // STATIC METHOD FUNCTIONAL APPLICATIONS MAPPINGS
  // =========================================================================

  @SuppressWarnings("resource")
  protected static JsonObject readShakespeareApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String scenario = parameters.getOrDefault("scenario", "OPTION");
    String table = parameters.getOrDefault("table", TestConstants.SHAKESPEARE_TABLE);
    String backgroundThreads = parameters.get("bqBackgroundThreadsPerStream");

    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readShakespeareApp")
            .getOrCreate()
            .newSession();
    org.apache.spark.sql.DataFrameReader reader = spark.read().format("bigquery");

    if (backgroundThreads != null) {
      reader = reader.option("bqBackgroundThreadsPerStream", backgroundThreads);
    }

    Dataset<Row> df = null;
    if ("SIMPLIFIED".equals(scenario)) {
      df = reader.load(table);
    } else {
      df = reader.option("table", table).load();
    }

    if (backgroundThreads != null) {
      // Stops a read early, which closes the background parsing threads before they finish the
      // stream.
      df.head();
    }

    JsonObject result = generateShakespeareTestValues(df);
    result.addProperty("status", "success");
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readSchemaPrunedApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset)
            .option("table", ALL_TYPES_TABLE_NAME)
            .load();

    List<Row> rows =
        df.select("str", "nested_struct.str", "nested_struct.inner_struct.str").collectAsList();

    JsonObject result = new JsonObject();
    if (rows.isEmpty()) {
      result.addProperty("status", "failed");
      result.addProperty("error", "No rows returned by query");
      return result;
    }
    Row res = rows.get(0);
    result.addProperty("status", "success");
    result.addProperty("strVal", res.getString(0));
    result.addProperty("nestedStrVal", res.getString(1));
    result.addProperty("innerStrVal", res.getString(2));
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readFilteredShakespeareApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String scenario = parameters.getOrDefault("scenario", "FILTERS");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");

    if ("COUNT_WITH_FILTERS".equals(scenario)) {
      long countResults =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("readDataFormat", "ARROW")
              .load()
              .where("word_count = 1 OR corpus_date = 0")
              .count();
      long countAfterCollect =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("readDataFormat", "ARROW")
              .load()
              .where("word_count = 1 OR corpus_date = 0")
              .collectAsList()
              .size();
      result.addProperty("countResults", countResults);
      result.addProperty("countAfterCollect", countAfterCollect);
    } else {
      Dataset<Row> df = spark.read().format("bigquery").load(TestConstants.SHAKESPEARE_TABLE);
      result.addProperty("count", df.count());
      boolean filtersCorrect = true;
      for (Map.Entry<String, Collection<String>> entry : FILTER_DATA.entrySet()) {
        List<String> firstWords =
            Arrays.asList(
                (String[])
                    df.select("word")
                        .where(entry.getKey())
                        .distinct()
                        .as(Encoders.STRING())
                        .sort("word")
                        .take(3));
        if (!firstWords.containsAll(entry.getValue())) {
          filtersCorrect = false;
          break;
        }
      }
      result.addProperty("filtersCorrect", filtersCorrect);
    }
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readSchemaMetadataApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String scenario = parameters.getOrDefault("scenario", "SCHEMA");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");

    if ("NON_EXISTENT".equals(scenario)) {
      spark.read().format("bigquery").option("table", testTable).load();
    } else if ("USER_DEFINED".equals(scenario)) {
      StructType expectedSchema =
          new StructType(
              new StructField[] {
                new StructField("whatever", DataTypes.ByteType, true, Metadata.empty())
              });
      Dataset<Row> table =
          spark
              .read()
              .schema(expectedSchema)
              .format("bigquery")
              .option("table", TestConstants.SHAKESPEARE_TABLE)
              .load();
      result.add("resultSchema", convertSchemaToJsonObject(table.schema()));
    } else {
      Dataset<Row> df =
          spark
              .read()
              .format("bigquery")
              .option("dataset", testDataset)
              .option("table", ALL_TYPES_TABLE_NAME)
              .load();
      result.addProperty(
          "sizeInBytes", df.queryExecution().analyzed().stats().sizeInBytes().longValue());
      result.add("resultSchema", convertSchemaToJsonObject(df.schema()));
    }
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readHeadTimeoutApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    spark
        .read()
        .format("bigquery")
        .option("table", LARGE_TABLE)
        .load()
        .select(LARGE_TABLE_FIELD)
        .head();
    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readUnhandledFilterStructApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("table", "bigquery-public-data:samples.github_nested")
            .option("filter", "url like '%spark'")
            .load();

    List<Row> rows = df.select("url").where("repository is not null").collectAsList();
    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("rowCount", rows.size());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readNestedStructProjectionWithFilterApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> df =
        spark.read().format("bigquery").load("bigquery-public-data:samples.github_nested");

    List<Row> rows = df.select("url").where("repository is not null").collectAsList();
    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("rowCount", rows.size());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readMaterializedViewApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String scenario = parameters.getOrDefault("scenario", "WITH_MATERIALIZATION");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> df = null;

    if ("NO_MATERIALIZATION".equals(scenario)) {
      df =
          spark
              .read()
              .format("bigquery")
              .option("dataset", testDataset)
              .option("table", TestConstants.SHAKESPEARE_VIEW)
              .option("viewsEnabled", "true")
              .load();
    } else {
      String proj = parameters.get("viewMaterializationProject");
      df =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data:bigqueryml_ncaa.cume_games_view")
              .option("viewsEnabled", "true")
              .option("viewMaterializationProject", proj)
              .option("viewMaterializationDataset", testDataset)
              .load();
    }

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("count", df.count());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readCompressedCodecsApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String scenario = parameters.getOrDefault("scenario", "OR_FILTER");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    JsonObject result = new JsonObject();
    result.addProperty("status", "success");

    if ("ARROW_COMPRESSION".equals(scenario)) {
      List<Row> avroResults =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("filter", "word_count = 1 OR corpus_date = 0")
              .option("readDataFormat", "AVRO")
              .load()
              .sort("word", "word_count", "corpus", "corpus_date")
              .collectAsList();
      String arrowCodec = parameters.get("arrowCompressionCodec");
      List<Row> arrowCodecResults =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("readDataFormat", "ARROW")
              .option("arrowCompressionCodec", arrowCodec)
              .load()
              .where("word_count = 1 OR corpus_date = 0")
              .sort("word", "word_count", "corpus", "corpus_date")
              .collectAsList();
      result.addProperty("matches", avroResults.equals(arrowCodecResults));
    } else if ("RESPONSE_COMPRESSION".equals(scenario)) {
      String format = parameters.get("readDataFormat");
      List<Row> arrowResultsUncompressed =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("readDataFormat", "ARROW")
              .load()
              .where("word_count = 1 OR corpus_date = 0")
              .sort("word", "word_count", "corpus", "corpus_date")
              .collectAsList();
      List<Row> formatCodecResults =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("readDataFormat", format)
              .option("responseCompressionCodec", "RESPONSE_COMPRESSION_CODEC_LZ4")
              .load()
              .where("word_count = 1 OR corpus_date = 0")
              .sort("word", "word_count", "corpus", "corpus_date")
              .collectAsList();
      result.addProperty("matches", arrowResultsUncompressed.equals(formatCodecResults));
    } else {
      List<Row> avroResults =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("filter", "word_count = 1 OR corpus_date = 0")
              .option("readDataFormat", "AVRO")
              .load()
              .sort("word", "word_count", "corpus", "corpus_date")
              .collectAsList();
      List<Row> arrowResults =
          spark
              .read()
              .format("bigquery")
              .option("table", "bigquery-public-data.samples.shakespeare")
              .option("readDataFormat", "ARROW")
              .load()
              .where("word_count = 1 OR corpus_date = 0")
              .sort("word", "word_count", "corpus", "corpus_date")
              .collectAsList();
      result.addProperty("matches", avroResults.equals(arrowResults));
    }
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readBigLakeTableApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset)
            .option("table", testTable)
            .load();

    JsonObject result = generateShakespeareTestValues(df);
    result.addProperty("status", "success");
    return result;
  }

  protected static JsonObject generateShakespeareTestValues(Dataset<Row> df) {
    JsonObject result = new JsonObject();
    result.addProperty("count", df.count());
    result.add("resultSchema", convertSchemaToJsonObject(df.schema()));
    JsonArray firstWords = new JsonArray(3);
    Arrays.asList(
            (String[])
                df.select("word")
                    .where("word >= 'a' AND word not like '%\\'%'")
                    .distinct()
                    .as(Encoders.STRING())
                    .sort("word")
                    .take(3))
        .forEach(firstWords::add);
    result.add("firstWords", firstWords);
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readTableSnapshotApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String snapshot = parameters.get("snapshot");
    String allTypes = parameters.get("allTypes");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();

    Row[] allTypesRows =
        (Row[])
            spark
                .read()
                .format("bigquery")
                .option("dataset", testDataset)
                .option("table", allTypes)
                .load()
                .collect();
    Row[] snapshotRows =
        (Row[])
            spark
                .read()
                .format("bigquery")
                .option("dataset", testDataset)
                .option("table", snapshot)
                .load()
                .collect();

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("matches", Arrays.equals(allTypesRows, snapshotRows));
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readSqlCountStarApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readSqlCountStarApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> shakespeare =
        spark.read().format("bigquery").load(TestConstants.SHAKESPEARE_TABLE);
    shakespeare.createOrReplaceTempView("shakespeare");
    spark
        .read()
        .format("bigquery")
        .load(parameters.get("emptyTable"))
        .createOrReplaceTempView("empty_table");
    spark
        .read()
        .format("bigquery")
        .load(parameters.get("unalignedTable"))
        .createOrReplaceTempView("unaligned_table");
    spark
        .read()
        .format("bigquery")
        .load(parameters.get("largeTable"))
        .createOrReplaceTempView("large_table");

    Map<String, String> queries =
        ImmutableMap.<String, String>builder()
            .put("countStar", "SELECT COUNT(*) FROM shakespeare")
            .put("countOne", "SELECT COUNT(1) FROM shakespeare")
            .put("emptyTable", "SELECT COUNT(*) FROM empty_table")
            .put("unalignedTable", "SELECT COUNT(*) FROM unaligned_table")
            .put(
                "coalesceOne",
                "SELECT COUNT(*) FROM (SELECT /*+ COALESCE(1) */ 1 FROM unaligned_table)")
            .put(
                "unionAll",
                "SELECT COUNT(*) FROM (SELECT 1 FROM shakespeare UNION ALL SELECT 1 FROM"
                    + " unaligned_table)")
            .put(
                "coalesceLimit",
                "SELECT COUNT(*) FROM (SELECT /*+ COALESCE(1) */ 1 FROM shakespeare LIMIT 1000)")
            .put("filtered", "SELECT COUNT(*) FROM shakespeare WHERE corpus = 'hamlet'")
            .put("filteredToZero", "SELECT COUNT(*) FROM shakespeare WHERE word_count < 0")
            .put("largeTable", "SELECT COUNT(*) FROM large_table")
            .build();
    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    for (Map.Entry<String, String> query : queries.entrySet()) {
      result.addProperty(query.getKey(), spark.sql(query.getValue()).head().getLong(0));
    }
    result.addProperty("dataFrameCount", shakespeare.count());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readWithSnapshotTimeMillisApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readWithSnapshotTimeMillisApp")
            .getOrCreate()
            .newSession();
    org.apache.spark.sql.DataFrameReader reader =
        spark.read().format("bigquery").option("dataset", testDataset).option("table", testTable);
    String snapshotTimeMillis = parameters.get("snapshotTimeMillis");
    if (snapshotTimeMillis != null) {
      reader = reader.option("snapshotTimeMillis", snapshotTimeMillis);
    }
    Dataset<Row> df = reader.load();
    String filter = parameters.get("filter");
    if (filter != null) {
      df = df.where(filter);
    }

    JsonArray rows = new JsonArray();
    for (Row row : df.sort("id").collectAsList()) {
      rows.add(row.getLong(0) + ":" + row.getString(1));
    }
    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.add("rows", rows);
    result.addProperty("count", df.count());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readTableWithSpacesApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String tableId = parameters.get("tableId");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();

    Dataset<Row> df = spark.read().format("bigquery").load(tableId);
    Dataset<Row> filteredDf =
        spark.read().format("bigquery").option("filter", "id > 1").load(tableId);
    List<Row> rows = filteredDf.sort("id").collectAsList();

    JsonObject result = new JsonObject();
    if (rows.isEmpty()) {
      result.addProperty("status", "failed");
      result.addProperty("error", "No rows returned by filtered query");
      return result;
    }
    result.addProperty("status", "success");
    result.addProperty("count", df.count());
    result.addProperty("filteredCount", filteredDf.count());
    result.addProperty("sortedFirstId", rows.get(0).getLong(0));
    result.addProperty("sortedFirstData", rows.get(0).getString(1));
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readEmptyTableApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readEmptyTableApp")
            .getOrCreate()
            .newSession();

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    for (String format : ImmutableList.of("ARROW", "AVRO")) {
      Dataset<Row> df =
          spark
              .read()
              .format("bigquery")
              .option("dataset", testDataset)
              .option("table", testTable)
              .option("readDataFormat", format)
              .load();
      JsonObject formatResult = new JsonObject();
      formatResult.addProperty("schema", df.schema().simpleString());
      formatResult.addProperty("collectedRows", df.collectAsList().size());
      result.add(format, formatResult);
    }
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readSessionTimeoutApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String scenario = parameters.getOrDefault("scenario", "HIGH_TIMEOUT");
    String table = parameters.get("table");
    int timeout = Integer.parseInt(parameters.get("timeout"));
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();

    org.apache.spark.sql.DataFrameReader reader =
        spark
            .read()
            .format("bigquery")
            .option("table", table)
            .option("createReadSessionTimeoutInSeconds", timeout);

    Dataset<Row> df = null;
    if ("LOW_TIMEOUT".equals(scenario)) {
      df = reader.option("preferredMinParallelism", "9000").load();
      df.where(
              "views>1000 AND title='Google' AND DATE(datehour) BETWEEN DATE('2021-01-01') AND DATE('2021-07-01')")
          .collect();
    } else {
      df = reader.load();
      df.collectAsList();
    }

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readNestedFieldProjectionApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> githubNestedDF =
        spark.read().format("bigquery").load("bigquery-public-data:samples.github_nested");
    List<Row> repositoryUrlRows =
        githubNestedDF
            .filter(
                "repository.has_downloads = true AND url = 'https://github.com/googleapi/googleapi'")
            .select("repository.url")
            .collectAsList();

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("rowCount", repositoryUrlRows.size());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readFilteredTimestampApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    String originalSessionTz = spark.conf().get("spark.sql.session.timeZone");
    try {
      spark.conf().set("spark.sql.session.timeZone", "UTC");
      Dataset<Row> df =
          spark
              .read()
              .format("bigquery")
              .option("dataset", testDataset)
              .option("table", testTable)
              .load();
      Dataset<Row> filteredDF =
          df.where(df.apply("eventTime").between("2023-01-09 10:00:00", "2023-01-09 10:00:00"));
      List<Row> resultList = filteredDF.collectAsList();

      JsonObject result = new JsonObject();
      if (resultList.isEmpty()) {
        result.addProperty("status", "failed");
        result.addProperty("error", "No rows returned by filtered eventTime query");
        return result;
      }
      result.addProperty("status", "success");
      result.addProperty("rowCount", resultList.size());
      Row head = resultList.get(0);
      result.addProperty(
          "eventTimeMillis", ((Timestamp) head.get(head.fieldIndex("eventTime"))).getTime());
      return result;
    } finally {
      spark.conf().set("spark.sql.session.timeZone", originalSessionTz);
    }
  }

  @SuppressWarnings("resource")
  protected static JsonObject readArrowTimestampRebaseApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    String originalSessionTz = spark.conf().get("spark.sql.session.timeZone");
    try {
      spark.conf().set("spark.sql.session.timeZone", "UTC");
      List<Row> rowsWithoutRebase =
          spark
              .read()
              .format("bigquery")
              .option("dataset", testDataset)
              .option("table", testTable)
              .option("readDataFormat", "ARROW")
              .option("enableArrowTimestampRebase", "false")
              .load()
              .collectAsList();
      List<Row> rowsWithRebase =
          spark
              .read()
              .format("bigquery")
              .option("dataset", testDataset)
              .option("table", testTable)
              .option("readDataFormat", "ARROW")
              .option("enableArrowTimestampRebase", "true")
              .load()
              .collectAsList();

      JsonObject result = new JsonObject();
      if (rowsWithoutRebase.isEmpty() || rowsWithRebase.isEmpty()) {
        result.addProperty("status", "failed");
        result.addProperty("error", "No rows returned by query");
        return result;
      }
      Row withoutRebase = rowsWithoutRebase.get(0);
      Row withRebase = rowsWithRebase.get(0);

      result.addProperty("status", "success");
      result.addProperty(
          "withoutRebaseMillis",
          ((Timestamp) withoutRebase.get(withoutRebase.fieldIndex("ts"))).getTime());
      result.addProperty(
          "withRebaseMillis", ((Timestamp) withRebase.get(withRebase.fieldIndex("ts"))).getTime());
      return result;
    } finally {
      spark.conf().set("spark.sql.session.timeZone", originalSessionTz);
    }
  }

  @SuppressWarnings("resource")
  protected static JsonObject readPushDateTimePredicateApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset)
            .option("table", testTable)
            .load()
            .where("orderDateTime < '2023-10-25 10:00:00'");

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("count", df.count());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readPseudoColumnsRuntimeFilteringApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String scenario = parameters.get("scenario");
    String filter = parameters.get("filter");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();

    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset)
            .option("table", testTable)
            .option("filter", filter)
            .load()
            .select("orderId");
    List<Row> rows = df.join(df, "orderId").orderBy("orderId").collectAsList();

    JsonObject result = new JsonObject();
    if (rows.size() < 2) {
      result.addProperty("status", "failed");
      result.addProperty("error", "Fewer than 2 rows returned by query (got " + rows.size() + ")");
      return result;
    }
    result.addProperty("status", "success");
    result.addProperty("rowCount", rows.size());
    result.addProperty("firstId", rows.get(0).getLong(0));
    result.addProperty("secondId", rows.get(1).getLong(0));
    return result;
  }

  /**
   * Joins a fact table with a filtered dimension table and reports whether Spark planned Dynamic
   * Partition Pruning (DPP) on the fact scan.
   *
   * <p>With the default {@code
   * spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly=true}, Spark applies the DPP
   * filter when the dimension side is broadcast, i.e. when the connector reports a dimension size
   * below {@code spark.sql.autoBroadcastJoinThreshold}. In that case the fact scan's runtime
   * filters contain a {@code dynamicpruningexpression} other than {@code
   * dynamicpruningexpression(true)}. The executed plan is returned for inspection.
   */
  @SuppressWarnings("resource")
  protected static JsonObject readDynamicPartitionPruningJoinApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("ReadIntegrationTestApp")
            .getOrCreate()
            .newSession();
    // Pin the settings DPP depends on. AQE is disabled so that the executed plan is final before
    // the query runs.
    spark.conf().set("spark.sql.adaptive.enabled", "false");
    spark.conf().set("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true");
    spark.conf().set("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly", "true");
    spark
        .conf()
        .set(
            "spark.sql.autoBroadcastJoinThreshold",
            String.valueOf(DPP_AUTO_BROADCAST_THRESHOLD_BYTES));

    Dataset<Row> fact =
        spark.read().format("bigquery").load(testDataset + "." + parameters.get("factTable"));
    Dataset<Row> filteredDim =
        spark
            .read()
            .format("bigquery")
            .load(testDataset + "." + parameters.get("dimTable"))
            .where("year = " + DPP_FILTERED_YEAR);
    Dataset<Row> joined = fact.join(filteredDim, "date_sk").select("id");

    String executedPlan = joined.queryExecution().executedPlan().toString();
    long rowCount = joined.collectAsList().size();

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("rowCount", rowCount);
    result.addProperty(
        "dimSizeInBytes",
        filteredDim.queryExecution().optimizedPlan().stats().sizeInBytes().toString());
    result.addProperty("executedPlan", executedPlan);
    result.addProperty("broadcastJoin", executedPlan.contains("BroadcastHashJoin"));
    result.addProperty(
        "dynamicPruningApplied",
        executedPlan.contains("dynamicpruningexpression(")
            && !executedPlan.contains("dynamicpruningexpression(true)"));
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readExecuteCommandApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String query = parameters.get("query");
    // @SuppressWarnings("resource") is required because this helper uses newSession().
    // In-process Spark tests are designed to be isolated; closing a newSession()
    // will break session context for subsequent tests. Do not close this session.
    @SuppressWarnings("resource")
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readExecuteCommandApp")
            .getOrCreate()
            .newSession();
    scala.collection.immutable.Map emptyScalaMap = scala.collection.immutable.Map$.MODULE$.empty();

    java.lang.reflect.Method executeCommandMethod =
        spark
            .getClass()
            .getMethod(
                "executeCommand", String.class, String.class, scala.collection.immutable.Map.class);
    @SuppressWarnings("unchecked")
    Dataset<Row> output =
        (Dataset<Row>) executeCommandMethod.invoke(spark, "bigquery", query, emptyScalaMap);

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("count", output.count());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readDataTypesApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readDataTypesApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> allTypesTable =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset)
            .option("table", ALL_TYPES_TABLE_NAME)
            .load();
    boolean isTimestampNTZType =
        Boolean.parseBoolean(parameters.getOrDefault("timestamp_ntz_type", "false"));
    List<org.apache.spark.sql.Column> cols = new ArrayList<>(TestConstants.ALL_TYPES_TABLE_COLS);
    if (isTimestampNTZType) {
      cols.set(
          6,
          org.apache.spark.sql.functions.lit("2019-03-18T01:23:45.678901").cast("timestamp_ntz"));
    }
    Row expectedValues =
        spark.range(1).select(cols.toArray(new org.apache.spark.sql.Column[0])).head();
    Row row = allTypesTable.head();
    IntegrationTestUtils.compareRows(row, expectedValues);

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readCustomAccessTokenProviderApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readCustomAccessTokenProviderApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> df =
        spark
            .read()
            .format("bigquery")
            .option(
                "gcpAccessTokenProvider",
                DefaultCredentialsDelegateAccessTokenProvider.class.getCanonicalName())
            .load(TestConstants.SHAKESPEARE_TABLE);

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("count", df.count());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readAccessTokenProviderConfigOnlyApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    String credentialsPath = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readAccessTokenProviderConfigOnlyApp")
            .getOrCreate()
            .newSession();
    org.apache.spark.sql.DataFrameReader reader = spark.read().format("bigquery");
    if (credentialsPath != null && !credentialsPath.isEmpty()) {
      reader = reader.option("gcpAccessTokenProviderConfig", credentialsPath);
    }
    Dataset<Row> df = reader.load(TestConstants.SHAKESPEARE_TABLE);

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.addProperty("count", df.count());
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readRejectsNonAccessTokenProviderAndPolicyOverridesApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder(
                "readRejectsNonAccessTokenProviderAndPolicyOverridesApp")
            .getOrCreate()
            .newSession();
    java.nio.file.Path tempDir = java.nio.file.Files.createTempDirectory("sbc-it-cwe470");
    java.io.File targetFile = tempDir.resolve("should-not-be-created.txt").toFile();
    try {
      RuntimeException cwe470Error =
          assertThrows(
              RuntimeException.class,
              () ->
                  spark
                      .read()
                      .format("bigquery")
                      .option("gcpAccessTokenProvider", "java.io.FileOutputStream")
                      .option("gcpAccessTokenProviderConfig", targetFile.getAbsolutePath())
                      .load(TestConstants.SHAKESPEARE_TABLE)
                      .count());
      String cwe470Message = assertCauseChainContains(cwe470Error, "does not implement");
      assertThat(targetFile.exists()).isFalse();

      RuntimeException allowlistOptionError =
          assertThrows(
              RuntimeException.class,
              () ->
                  spark
                      .read()
                      .format("bigquery")
                      .option(
                          "gcpAccessTokenProviderAllowlist",
                          DefaultCredentialsDelegateAccessTokenProvider.class.getCanonicalName())
                      .load(TestConstants.SHAKESPEARE_TABLE)
                      .count());
      assertCauseChainContains(allowlistOptionError, "cannot be set via per-query options");

      Option<SparkSession> previousActive = SparkSession.getActiveSession();
      SparkSession.setActiveSession(spark);
      spark.conf().set("spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "false");
      try {
        RuntimeException runtimeSessionError =
            assertThrows(
                RuntimeException.class,
                () ->
                    spark.read().format("bigquery").load(TestConstants.SHAKESPEARE_TABLE).count());
        assertCauseChainContains(runtimeSessionError, "cannot be set or modified at runtime");
      } finally {
        spark.conf().unset("spark.datasource.bigquery.restrictCredentialOptionsToStaticConf");
        if (previousActive.isDefined()) {
          SparkSession.setActiveSession(previousActive.get());
        } else {
          SparkSession.clearActiveSession();
        }
      }

      JsonObject result = new JsonObject();
      result.addProperty("status", "success");
      result.addProperty("errorMessage", cwe470Message);
      return result;
    } finally {
      targetFile.delete();
      java.nio.file.Files.deleteIfExists(tempDir);
    }
  }

  @SuppressWarnings("resource")
  protected static JsonObject readEmptyProjectionFilterApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readEmptyProjectionFilterApp")
            .getOrCreate()
            .newSession();
    JsonObject result = new JsonObject();
    for (String format : Arrays.asList("ARROW", "AVRO")) {
      long nonOptimizedFullCount =
          spark
              .read()
              .format("bigquery")
              .option("optimizedEmptyProjection", "false")
              .option("readDataFormat", format)
              .load(TestConstants.SHAKESPEARE_TABLE)
              .count();
      long expectedFilteredCount =
          spark
              .read()
              .format("bigquery")
              .option("optimizedEmptyProjection", "false")
              .option("readDataFormat", format)
              .load(TestConstants.SHAKESPEARE_TABLE)
              .where("corpus_date > 0")
              .count();
      long filterOptionCount =
          spark
              .read()
              .format("bigquery")
              .option("filter", "corpus_date > 0")
              .option("readDataFormat", format)
              .load(TestConstants.SHAKESPEARE_TABLE)
              .count();
      result.addProperty("nonOptimizedFullCount_" + format, nonOptimizedFullCount);
      result.addProperty("expectedFilteredCount_" + format, expectedFilteredCount);
      result.addProperty("filterOptionCount_" + format, filterOptionCount);
    }

    // Construct the sentinel via CONCAT so the evaluated string never appears literally in the
    // filter text (avoiding false positives if Storage Read API echoes row_restriction).
    String sentinel = "cwe89_sql_injection_sentinel";
    String injectedFilter =
        "IF(TRUE, ERROR((SELECT CONCAT('cwe89_', 'sql_injection_sentinel'))), TRUE)";
    Exception injectionFailure =
        assertThrows(
            Exception.class,
            () ->
                spark
                    .read()
                    .format("bigquery")
                    .option("filter", injectedFilter)
                    .load(TestConstants.SHAKESPEARE_TABLE)
                    .count());
    String allMessages =
        Throwables.getCausalChain(injectionFailure).stream()
            .map(Throwable::getMessage)
            .filter(msg -> msg != null)
            .collect(Collectors.joining(" | "));
    assertWithMessage(
            "SQL injection payload must not be evaluated by BigQuery SQL; error chain: %s",
            allMessages)
        .that(allMessages)
        .doesNotContain(sentinel);
    assertWithMessage(
            "Expected Storage Read API INVALID_ARGUMENT rejection for subquery in row_restriction;"
                + " error chain: %s",
            allMessages)
        .that(allMessages)
        .contains("INVALID_ARGUMENT");
    result.addProperty("status", "success");
    result.addProperty("injectionError", allMessages);
    return result;
  }

  @SuppressWarnings("resource")
  protected static JsonObject readExplicitCredentialsOnlyIsolatesGlobalAuthApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder(
                "readExplicitCredentialsOnlyIsolatesGlobalAuthApp")
            .getOrCreate()
            .newSession();
    Option<SparkSession> previousActive = SparkSession.getActiveSession();
    try {
      SparkSession.setActiveSession(spark);
      spark.conf().set("spark.datasource.bigquery.gcpAccessToken", "invalid-global-access-token");
      spark
          .conf()
          .set(
              "spark.datasource.bigquery.gcpImpersonationServiceAccount",
              "nonexistent@invalid.iam.gserviceaccount.com");
      spark
          .conf()
          .set(
              "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.MixedCaseUser",
              "nonexistent-user@invalid.iam.gserviceaccount.com");
      spark
          .conf()
          .set(
              "spark.datasource.bigquery.credentialsScopes",
              "https://www.googleapis.com/auth/bigquery.readonly");
      // Isolated AccessTokenProvider succeeds despite invalid global token and impersonation.
      long isolatedCount =
          spark
              .read()
              .format("bigquery")
              .option(
                  "gcpAccessTokenProvider",
                  DefaultCredentialsDelegateAccessTokenProvider.class.getCanonicalName())
              .option("useExplicitCredentialsOnly", "true")
              .load(TestConstants.SHAKESPEARE_TABLE)
              .count();

      // useExplicitCredentialsOnly without explicit credentials fails closed (no ADC fallback).
      RuntimeException missingCredError =
          assertThrows(
              RuntimeException.class,
              () ->
                  spark
                      .read()
                      .format("bigquery")
                      .option("useExplicitCredentialsOnly", "true")
                      .load(TestConstants.SHAKESPEARE_TABLE)
                      .count());
      assertCauseChainContains(missingCredError, "requires at least one explicit credential");

      JsonObject result = new JsonObject();
      result.addProperty("status", "success");
      result.addProperty("isolatedCount", isolatedCount);

      // Verify lower-precedence per-query gcpAccessToken supersedes higher-precedence invalid
      // global gcpAccessTokenProvider/gcpAccessTokenProviderConfig without
      // useExplicitCredentialsOnly.
      spark.conf().unset("spark.datasource.bigquery.gcpImpersonationServiceAccount");
      spark
          .conf()
          .unset("spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.MixedCaseUser");
      spark.conf().unset("spark.datasource.bigquery.credentialsScopes");
      spark
          .conf()
          .set(
              "spark.datasource.bigquery.gcpAccessTokenProvider",
              "com.example.NonExistentGlobalProvider");
      spark
          .conf()
          .set("spark.datasource.bigquery.gcpAccessTokenProviderConfig", "/nonexistent/global");
      String validAccessToken =
          new DefaultCredentialsDelegateAccessTokenProvider().getAccessToken().getTokenValue();
      long accessTokenCount =
          spark
              .read()
              .format("bigquery")
              .option("gcpAccessToken", validAccessToken)
              .load(TestConstants.SHAKESPEARE_TABLE)
              .count();
      result.addProperty("accessTokenCount", accessTokenCount);

      // When GOOGLE_APPLICATION_CREDENTIALS is available, also verify lower-precedence per-query
      // credentialsFile supersedes higher-precedence global gcpAccessTokenProvider/gcpAccessToken.
      String credentialsPath = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
      if (credentialsPath != null && !credentialsPath.isEmpty()) {
        long credentialsFileCount =
            spark
                .read()
                .format("bigquery")
                .option("credentialsFile", credentialsPath)
                .load(TestConstants.SHAKESPEARE_TABLE)
                .count();
        result.addProperty("credentialsFileCount", credentialsFileCount);
      }
      return result;
    } finally {
      spark.conf().unset("spark.datasource.bigquery.gcpAccessToken");
      spark.conf().unset("spark.datasource.bigquery.gcpAccessTokenProvider");
      spark.conf().unset("spark.datasource.bigquery.gcpAccessTokenProviderConfig");
      spark.conf().unset("spark.datasource.bigquery.gcpImpersonationServiceAccount");
      spark
          .conf()
          .unset("spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.MixedCaseUser");
      spark.conf().unset("spark.datasource.bigquery.credentialsScopes");
      if (previousActive.isDefined()) {
        SparkSession.setActiveSession(previousActive.get());
      } else {
        SparkSession.clearActiveSession();
      }
    }
  }

  private static String assertCauseChainContains(Throwable thrown, String expectedSubstring) {
    List<String> messages =
        Throwables.getCausalChain(thrown).stream()
            .map(Throwable::getMessage)
            .filter(msg -> msg != null)
            .collect(Collectors.toList());
    Optional<String> matched =
        messages.stream().filter(msg -> msg.contains(expectedSubstring)).findFirst();
    assertWithMessage(
            "Expected causal chain to contain '%s', actual messages: %s",
            expectedSubstring, messages)
        .that(matched.isPresent())
        .isTrue();
    return matched.get();
  }

  @SuppressWarnings("resource")
  protected static JsonObject readNumRowsBeforePruningMetricApp(
      String testDataset, String testTable, Map<String, String> parameters) throws Exception {
    SparkSession spark =
        IntegrationTestUtils.createSparkSessionBuilder("readNumRowsBeforePruningMetricApp")
            .getOrCreate()
            .newSession();
    Dataset<Row> tableDf =
        spark
            .read()
            .format("bigquery")
            .load(TestConstants.SHAKESPEARE_TABLE)
            .where("corpus = 'hamlet'");
    tableDf.collectAsList();

    Dataset<Row> viewDf =
        spark
            .read()
            .format("bigquery")
            .option("dataset", testDataset)
            .option("table", TestConstants.SHAKESPEARE_VIEW)
            .option("viewsEnabled", "true")
            .load()
            .where("corpus = 'hamlet'");
    viewDf.collectAsList();

    JsonObject result = new JsonObject();
    result.addProperty("status", "success");
    result.add(
        "table", scanMetrics(tableDf, "numRowsBeforePruning", "rawInputRows", "numOutputRows"));
    result.add("view", scanMetrics(viewDf, "numRowsBeforePruning", "rawInputRows"));
    return result;
  }

  private static JsonObject scanMetrics(Dataset<Row> df, String... names) {
    SparkPlan plan = df.queryExecution().executedPlan();
    if (plan instanceof AdaptiveSparkPlanExec) {
      plan = ((AdaptiveSparkPlanExec) plan).executedPlan();
    }
    // Single-stage non-empty projection avoids AQE QueryStageExec and empty-projection nodes.
    Option<SparkPlan> scan = plan.find(node -> node instanceof DataSourceV2ScanExecBase);
    Preconditions.checkState(
        scan.isDefined(), "No DataSource V2 scan in the executed plan:\n%s", plan);
    JsonObject metrics = new JsonObject();
    for (String name : names) {
      Option<SQLMetric> metric = scan.get().metrics().get(name);
      if (metric.isDefined()) {
        metrics.addProperty(name, metric.get().value());
      }
    }
    return metrics;
  }

  // =========================================================================
  // JUNIT TEST CASES DELEGATION MAPPINGS
  // =========================================================================

  private void testShakespeareLocal(JsonObject result) {
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    assertThat(result.get("resultSchema").getAsJsonObject())
        .isEqualTo(convertSchemaToJsonObject(SHAKESPEARE_TABLE_SCHEMA_WITH_METADATA_COMMENT));
    List<String> firstWords =
        StreamSupport.stream(result.get("firstWords").getAsJsonArray().spliterator(), false)
            .map(JsonElement::getAsString)
            .collect(Collectors.toList());
    assertThat(firstWords).hasSize(3);
    assertThat(firstWords).containsExactly("a", "abaissiez", "abandon");
  }

  @Test
  public void testReadWithOption() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readShakespeareApp,
            "",
            "",
            ImmutableMap.of("scenario", "OPTION", "table", TestConstants.SHAKESPEARE_TABLE));
    testShakespeareLocal(result);
  }

  @Test
  public void testReadWithSimplifiedApi() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readShakespeareApp,
            "",
            "",
            ImmutableMap.of("scenario", "SIMPLIFIED", "table", TestConstants.SHAKESPEARE_TABLE));
    testShakespeareLocal(result);
  }

  /**
   * Whether the connector parses Arrow responses on background threads when {@code
   * bqBackgroundThreadsPerStream} is set. The DataSource V1 connector ignores the option.
   */
  protected boolean supportsBackgroundParsingThreads() {
    return true;
  }

  @Test
  public void testReadWith1BackgroundParsingThread() throws Exception {
    testReadWithBackgroundParsingThreads("1");
  }

  @Test
  public void testReadWith4BackgroundParsingThreads() throws Exception {
    testReadWithBackgroundParsingThreads("4");
  }

  // One thread and several threads take different code paths in
  // ArrowColumnBatchPartitionReaderContext.
  private void testReadWithBackgroundParsingThreads(String threads) throws Exception {
    assumeTrue(
        "background parsing threads are not supported by this connector",
        supportsBackgroundParsingThreads());
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readShakespeareApp,
            "",
            "",
            ImmutableMap.of(
                "scenario",
                "OPTION",
                "table",
                TestConstants.SHAKESPEARE_TABLE,
                "bqBackgroundThreadsPerStream",
                threads));
    testShakespeareLocal(result);
  }

  @Test
  public void testReadSchemaPruned() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readSchemaPrunedApp,
            testDataset.toString(),
            "",
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("strVal").getAsString()).isEqualTo("string");
    assertThat(result.get("nestedStrVal").getAsString()).isEqualTo("stringa");
    assertThat(result.get("innerStrVal").getAsString()).isEqualTo("stringaa");
  }

  @Test
  public void testFilters() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readFilteredShakespeareApp,
            "",
            "",
            ImmutableMap.of("scenario", "FILTERS"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    assertThat(result.get("filtersCorrect").getAsBoolean()).isTrue();
  }

  @Test
  public void testCountWithFilters() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readFilteredShakespeareApp,
            "",
            "",
            ImmutableMap.of("scenario", "COUNT_WITH_FILTERS"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("countResults").getAsLong())
        .isEqualTo(result.get("countAfterCollect").getAsLong());
  }

  @Test
  public void testKnownSizeInBytes() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readSchemaMetadataApp,
            testDataset.toString(),
            "",
            ImmutableMap.of("scenario", "SCHEMA"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("sizeInBytes").getAsLong()).isEqualTo(TestConstants.ALL_TYPES_TABLE_SIZE);
  }

  @Test
  public void testKnownSchema() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readSchemaMetadataApp,
            testDataset.toString(),
            "",
            ImmutableMap.of("scenario", "SCHEMA"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("resultSchema").getAsJsonObject())
        .isEqualTo(convertSchemaToJsonObject(allTypesTableSchema));
  }

  @Test
  public void testUserDefinedSchema() throws Exception {
    assumeTrue("user provided schema is not allowed for this connector", userProvidedSchemaAllowed);
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readSchemaMetadataApp,
            "",
            "",
            ImmutableMap.of("scenario", "USER_DEFINED"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    StructType expectedSchema =
        new StructType(
            new StructField[] {
              new StructField("whatever", DataTypes.ByteType, true, Metadata.empty())
            });
    assertThat(result.get("resultSchema").getAsJsonObject())
        .isEqualTo(convertSchemaToJsonObject(expectedSchema));
  }

  @Test
  public void testNonExistentSchema() {
    // Use a valid, unused table ID so the read reaches the BigQuery metadata lookup.
    String nonExistentTable = PROJECT_ID + "." + testDataset + "." + testTable;
    RuntimeException exception =
        assertThrows(
            "Trying to read a non existing table should throw an exception",
            RuntimeException.class,
            () -> {
              testRunner.run(
                  ReadIntegrationTestBase::readSchemaMetadataApp,
                  testDataset.toString(),
                  nonExistentTable,
                  ImmutableMap.of("scenario", "NON_EXISTENT"));
            });
    assertThat(exception).hasMessageThat().contains("Table " + nonExistentTable + " not found");
  }

  @Test(timeout = 10_000) // 10 seconds
  public void testHeadDoesNotTimeoutAndOOM() throws Exception {
    JsonObject result =
        testRunner.run(ReadIntegrationTestBase::readHeadTimeoutApp, "", "", ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
  }

  @Test
  public void testUnhandledFilterOnStruct() throws Exception {
    Assume.assumeThat(
        org.apache.spark.package$.MODULE$.SPARK_VERSION(), CoreMatchers.startsWith("3."));
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readUnhandledFilterStructApp, "", "", ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("rowCount").getAsInt()).isEqualTo(85);
  }

  @Test
  public void testNestedStructProjectionWithFilter() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readNestedStructProjectionWithFilterApp,
            "",
            "",
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("rowCount").getAsInt()).isGreaterThan(0);
  }

  @Test
  public void testQueryMaterializedView() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readMaterializedViewApp,
            testDataset.toString(),
            "",
            ImmutableMap.of(
                "scenario", "WITH_MATERIALIZATION", "viewMaterializationProject", PROJECT_ID));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isGreaterThan(1L);
  }

  @Test
  public void testQueryMaterializedView_noMaterializationDataset() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readMaterializedViewApp,
            testDataset.toString(),
            "",
            ImmutableMap.of("scenario", "NO_MATERIALIZATION"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isGreaterThan(1L);
  }

  @Test
  public void testOrAcrossColumnsAndFormats() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readCompressedCodecsApp,
            "",
            "",
            ImmutableMap.of("scenario", "OR_FILTER"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("matches").getAsBoolean()).isTrue();
  }

  @Test
  public void testArrowResponseCompressionCodec() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readCompressedCodecsApp,
            "",
            "",
            ImmutableMap.of("scenario", "RESPONSE_COMPRESSION", "readDataFormat", "ARROW"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("matches").getAsBoolean()).isTrue();
  }

  @Test
  public void testAvroResponseCompressionCodec() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readCompressedCodecsApp,
            "",
            "",
            ImmutableMap.of("scenario", "RESPONSE_COMPRESSION", "readDataFormat", "AVRO"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("matches").getAsBoolean()).isTrue();
  }

  @Test
  public void testArrowCompressionCodec() throws Exception {
    JsonObject result1 =
        testRunner.run(
            ReadIntegrationTestBase::readCompressedCodecsApp,
            "",
            "",
            ImmutableMap.of("scenario", "ARROW_COMPRESSION", "arrowCompressionCodec", "ZSTD"));
    assertThat(result1.get("status").getAsString()).isEqualTo("success");
    assertThat(result1.get("matches").getAsBoolean()).isTrue();

    JsonObject result2 =
        testRunner.run(
            ReadIntegrationTestBase::readCompressedCodecsApp,
            "",
            "",
            ImmutableMap.of("scenario", "ARROW_COMPRESSION", "arrowCompressionCodec", "LZ4_FRAME"));
    assertThat(result2.get("status").getAsString()).isEqualTo("success");
    assertThat(result2.get("matches").getAsBoolean()).isTrue();
  }

  @Test
  public void testReadFromBigLakeTable_csv() throws Exception {
    JsonObject result =
        testBigLakeTable(FormatOptions.csv(), TestConstants.SHAKESPEARE_CSV_FILENAME, "text/csv");
    testShakespeareLocal(result);
  }

  @Test
  public void testReadFromBigLakeTable_json() throws Exception {
    JsonObject result =
        testBigLakeTable(
            FormatOptions.json(), TestConstants.SHAKESPEARE_JSON_FILENAME, "application/json");
    testShakespeareLocal(result);
  }

  @Test
  public void testReadFromBigLakeTable_parquet() throws Exception {
    JsonObject result =
        testBigLakeTable(
            FormatOptions.parquet(),
            TestConstants.SHAKESPEARE_PARQUET_FILENAME,
            "application/octet-stream");
    testShakespeareLocal(result);
  }

  @Test
  public void testReadFromBigLakeTable_avro() throws Exception {
    JsonObject result =
        testBigLakeTable(
            FormatOptions.avro(),
            TestConstants.SHAKESPEARE_AVRO_FILENAME,
            "application/octet-stream");
    testShakespeareLocal(result);
  }

  private void uploadFileToGCS(String resourceName, String destinationURI, String contentType) {
    try {
      AcceptanceTestUtils.uploadToGcs(
          getClass().getResourceAsStream("/integration/" + resourceName),
          destinationURI,
          contentType);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private JsonObject testBigLakeTable(
      FormatOptions formatOptions, String dataFileName, String mimeType) throws Exception {
    String table = testTable + "_" + formatOptions.getType().toLowerCase(Locale.US);
    String sourceUri =
        String.format("gs://%s/%s/%s", TestConstants.TEMPORARY_GCS_BUCKET, table, dataFileName);
    uploadFileToGCS(dataFileName, sourceUri, mimeType);
    this.gcsObjectsToClean.add(sourceUri);
    IntegrationTestUtils.createBigLakeTable(
        testDataset.toString(),
        table,
        TestConstants.SHAKESPEARE_TABLE_SCHEMA,
        sourceUri,
        formatOptions);

    return testRunner.run(
        ReadIntegrationTestBase::readBigLakeTableApp,
        testDataset.toString(),
        table,
        ImmutableMap.of());
  }

  @Test
  public void testReadFromTableSnapshot() throws Exception {
    String snapshot =
        String.format("%s.%s.%s_snapshot", TestConstants.PROJECT_ID, testDataset, testTable);
    String allTypes =
        String.format(
            "%s.%s.%s", TestConstants.PROJECT_ID, testDataset, TestConstants.ALL_TYPES_TABLE_NAME);
    IntegrationTestUtils.runQuery(
        String.format("CREATE SNAPSHOT TABLE `%s` CLONE `%s`", snapshot, allTypes));

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readTableSnapshotApp,
            testDataset.toString(),
            "",
            ImmutableMap.of("snapshot", snapshot, "allTypes", allTypes));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("matches").getAsBoolean()).isTrue();
  }

  // COUNT(*) without selected columns takes the empty projection path, which gets the row count
  // from BigQuery and splits it across empty partitions instead of reading rows.
  @Test
  public void testSqlCountStar() throws Exception {
    String emptyTable = testDataset + "." + testTable + "_empty";
    String unalignedTable = testDataset + "." + testTable + "_unaligned";
    IntegrationTestUtils.runQuery(String.format("CREATE TABLE %s (id INT64)", emptyTable));
    // 257 rows, a prime, so the rows don't divide evenly across the partitions.
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE %s AS SELECT id FROM UNNEST(GENERATE_ARRAY(1, 257)) AS id",
            unalignedTable));
    // A public table with more rows than Integer.MAX_VALUE. COUNT(*) on it is answered from the
    // table metadata, so it doesn't scan the table.
    String largeTable = "bigquery-public-data.github_repos.files";
    Table largeTableInfo =
        bigQuery.getTable(TableId.of("bigquery-public-data", "github_repos", "files"));
    assertThat(largeTableInfo).isNotNull();
    assertThat(largeTableInfo.getNumRows()).isNotNull();
    long largeTableRows = largeTableInfo.getNumRows().longValue();
    assertThat(largeTableRows).isGreaterThan((long) Integer.MAX_VALUE);

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readSqlCountStarApp,
            testDataset.toString(),
            testTable,
            ImmutableMap.of(
                "emptyTable", emptyTable,
                "unalignedTable", unalignedTable,
                "largeTable", largeTable));

    assertThat(result.get("status").getAsString()).isEqualTo("success");
    long shakespeareRows = TestConstants.SHAKESPEARE_TABLE_NUM_ROWS;
    assertThat(result.get("countStar").getAsLong()).isEqualTo(shakespeareRows);
    assertThat(result.get("countOne").getAsLong()).isEqualTo(shakespeareRows);
    assertThat(result.get("dataFrameCount").getAsLong()).isEqualTo(shakespeareRows);
    assertThat(result.get("emptyTable").getAsLong()).isEqualTo(0);
    assertThat(result.get("unalignedTable").getAsLong()).isEqualTo(257);
    assertThat(result.get("coalesceOne").getAsLong()).isEqualTo(257);
    assertThat(result.get("unionAll").getAsLong()).isEqualTo(shakespeareRows + 257);
    assertThat(result.get("coalesceLimit").getAsLong()).isEqualTo(1000);
    assertThat(result.get("filtered").getAsLong()).isEqualTo(5318);
    assertThat(result.get("filteredToZero").getAsLong()).isEqualTo(0);
    assertThat(result.get("largeTable").getAsLong()).isEqualTo(largeTableRows);
  }

  @Test
  public void testReadWithSnapshotTimeMillis() throws Exception {
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE %s.%s (id INT64, name STRING) AS SELECT * FROM UNNEST([(1, 'a'), (2, 'b')])",
            testDataset, testTable));
    Table createdTable = bigQuery.getTable(testDataset.toString(), testTable);
    // BigQuery server times, so the test doesn't depend on the local clock.
    long creationTime = createdTable.getCreationTime();
    long beforeChanges = createdTable.getLastModifiedTime();
    // Time travel has millisecond precision, so make sure the changes below commit after
    // beforeChanges.
    Thread.sleep(1000);
    IntegrationTestUtils.runQuery(
        String.format("INSERT INTO %s.%s VALUES (3, 'c')", testDataset, testTable));
    IntegrationTestUtils.runQuery(
        String.format("UPDATE %s.%s SET name = 'z' WHERE id = 1", testDataset, testTable));

    JsonObject current = readWithSnapshotTimeMillis(ImmutableMap.of());
    assertThat(rowsOf(current)).containsExactly("1:z", "2:b", "3:c").inOrder();
    assertThat(current.get("count").getAsLong()).isEqualTo(3);

    JsonObject snapshot =
        readWithSnapshotTimeMillis(
            ImmutableMap.of("snapshotTimeMillis", String.valueOf(beforeChanges)));
    assertThat(rowsOf(snapshot)).containsExactly("1:a", "2:b").inOrder();
    assertThat(snapshot.get("count").getAsLong()).isEqualTo(2);

    JsonObject filteredSnapshot =
        readWithSnapshotTimeMillis(
            ImmutableMap.of(
                "snapshotTimeMillis", String.valueOf(beforeChanges), "filter", "name != 'b'"));
    assertThat(rowsOf(filteredSnapshot)).containsExactly("1:a");
    assertThat(filteredSnapshot.get("count").getAsLong()).isEqualTo(1);

    Exception beforeCreation =
        assertThrows(
            Exception.class,
            () ->
                readWithSnapshotTimeMillis(
                    ImmutableMap.of("snapshotTimeMillis", String.valueOf(creationTime - 60_000))));
    assertThat(beforeCreation).hasMessageThat().contains("Invalid time travel timestamp");
  }

  private JsonObject readWithSnapshotTimeMillis(Map<String, String> parameters) throws Exception {
    return testRunner.run(
        ReadIntegrationTestBase::readWithSnapshotTimeMillisApp,
        testDataset.toString(),
        testTable,
        parameters);
  }

  private static List<String> rowsOf(JsonObject result) {
    return StreamSupport.stream(result.getAsJsonArray("rows").spliterator(), false)
        .map(JsonElement::getAsString)
        .collect(Collectors.toList());
  }

  @Test
  public void testReadFromTableWithSpacesInName() throws Exception {
    String tableNameWithSpaces = testTable + " with spaces";
    String tableIdForBqSql =
        String.format("`%s`.`%s`", testDataset.toString(), tableNameWithSpaces);
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE %s (id INT64, data STRING) AS SELECT * FROM UNNEST([(1, 'foo'), (2, 'bar'), (3, 'baz')])",
            tableIdForBqSql));

    String tableIdForConnector =
        String.format("%s.%s", testDataset.toString(), tableNameWithSpaces);

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readTableWithSpacesApp,
            testDataset.toString(),
            "",
            ImmutableMap.of("tableId", tableIdForConnector));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isEqualTo(3L);
    assertThat(result.get("filteredCount").getAsLong()).isEqualTo(2L);
    assertThat(result.get("sortedFirstId").getAsLong()).isEqualTo(2L);
    assertThat(result.get("sortedFirstData").getAsString()).isEqualTo("bar");
  }

  @Test
  public void testReadEmptyTable() throws Exception {
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE %s.%s (id INT64, name STRING, tags ARRAY<STRING>,"
                + " nested STRUCT<a INT64, b STRING>)",
            testDataset, testTable));

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readEmptyTableApp,
            testDataset.toString(),
            testTable,
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    for (String format : ImmutableList.of("ARROW", "AVRO")) {
      JsonObject formatResult = result.getAsJsonObject(format);
      assertWithMessage(format)
          .that(formatResult.get("schema").getAsString())
          .isEqualTo(
              "struct<id:bigint,name:string,tags:array<string>,nested:struct<a:bigint,b:string>>");
      assertWithMessage(format).that(formatResult.get("collectedRows").getAsInt()).isEqualTo(0);
    }
  }

  @Test
  public void testCreateReadSessionTimeout() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readSessionTimeoutApp,
            "",
            "",
            ImmutableMap.of(
                "scenario",
                "HIGH_TIMEOUT",
                "table",
                TestConstants.SHAKESPEARE_TABLE,
                "timeout",
                "1000"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
  }

  @Test
  @Ignore("Test has become flaky")
  public void testCreateReadSessionTimeoutWithLessTimeOnHugeData() {
    assertThrows(
        "DEADLINE_EXCEEDED: deadline exceeded ",
        DeadlineExceededException.class,
        () -> {
          testRunner.run(
              ReadIntegrationTestBase::readSessionTimeoutApp,
              "",
              "",
              ImmutableMap.of(
                  "scenario",
                  "LOW_TIMEOUT",
                  "table",
                  TestConstants.PUBLIC_DATA_WIKIPEDIA_PAGEVIEWS_2021,
                  "timeout",
                  "1"));
        });
  }

  @Test
  public void testNestedFieldProjection() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readNestedFieldProjectionApp, "", "", ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("rowCount").getAsInt()).isEqualTo(4);
  }

  @Test
  public void testReadFilteredTimestampField() throws Exception {
    TimeZone.setDefault(TimeZone.getTimeZone("PST"));

    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` AS SELECT TIMESTAMP(\"2023-01-09 10:00:00\") as eventTime;",
            testDataset, testTable));

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readFilteredTimestampApp,
            testDataset.toString(),
            testTable,
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("rowCount").getAsInt()).isEqualTo(1);
    assertThat(result.get("eventTimeMillis").getAsLong())
        .isEqualTo(Timestamp.valueOf("2023-01-09 02:00:00").getTime());
  }

  @Test
  public void testArrowTimestampRebaseOption() throws Exception {
    assumeTrue(isRebaseDateTimeAvailable());

    TimeZone originalTz = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      IntegrationTestUtils.runQuery(
          String.format(
              "CREATE TABLE `%s.%s` AS SELECT TIMESTAMP('1500-01-01 00:00:00+00') AS ts;",
              testDataset, testTable));

      JsonObject result =
          testRunner.run(
              ReadIntegrationTestBase::readArrowTimestampRebaseApp,
              testDataset.toString(),
              testTable,
              ImmutableMap.of());
      assertThat(result.get("status").getAsString()).isEqualTo("success");

      long withoutRebase = result.get("withoutRebaseMillis").getAsLong();
      long withRebase = result.get("withRebaseMillis").getAsLong();

      assertThat(withoutRebase).isEqualTo(Timestamp.valueOf("1500-01-01 00:00:00").getTime());
      assertThat(withRebase).isNotEqualTo(withoutRebase);
    } finally {
      TimeZone.setDefault(originalTz);
    }
  }

  private static boolean isRebaseDateTimeAvailable() {
    try {
      Class.forName("org.apache.spark.sql.catalyst.util.RebaseDateTime");
      return true;
    } catch (ClassNotFoundException e) {
      return false;
    }
  }

  @Test
  public void testPushDateTimePredicate() throws Exception {
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INTEGER, %s DATETIME) "
                + "AS SELECT * FROM UNNEST([(1, DATETIME '2023-09-25 1:00:00'), "
                + "(2, DATETIME '2023-09-29 10:00:00'), (3, DATETIME '2023-10-30 17:30:00')])",
            testDataset, testTable, "orderId", "orderDateTime"));

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readPushDateTimePredicateApp,
            testDataset.toString(),
            testTable,
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isEqualTo(2L);
  }

  @Test
  public void testPseudoColumnsRuntimeFilteringDate() throws Exception {
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INT64) PARTITION BY _PARTITIONDATE ",
            testDataset, testTable, "orderId"));
    IntegrationTestUtils.runQuery(
        String.format(
            "INSERT INTO `%s.%s` (%s, _PARTITIONTIME) VALUES "
                + "(101, \"2024-01-05 00:00:00 UTC\"),"
                + "(102, \"2024-01-05 00:00:00 UTC\"),"
                + "(201, \"2024-01-10 00:00:00 UTC\"),"
                + "(202, \"2024-01-10 00:00:00 UTC\");",
            testDataset, testTable, "orderId"));
    String dt = "2024-01-05";

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readPseudoColumnsRuntimeFilteringApp,
            testDataset.toString(),
            testTable,
            ImmutableMap.of("scenario", "DATE", "filter", "_PARTITIONDATE = '" + dt + "'"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("rowCount").getAsInt()).isEqualTo(2);
    assertThat(result.get("firstId").getAsLong()).isEqualTo(101L);
    assertThat(result.get("secondId").getAsLong()).isEqualTo(102L);
  }

  @Test
  public void testPseudoColumnsRuntimeFilteringHour() throws Exception {
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s INT64) PARTITION BY TIMESTAMP_TRUNC(_PARTITIONTIME, HOUR) ",
            testDataset, testTable, "orderId"));
    IntegrationTestUtils.runQuery(
        String.format(
            "INSERT INTO `%s.%s` (%s, _PARTITIONTIME) VALUES "
                + "(101, \"2024-01-05 18:00:00 UTC\"),"
                + "(102, \"2024-01-05 18:00:00 UTC\"),"
                + "(201, \"2024-01-10 06:00:00 UTC\"),"
                + "(202, \"2024-01-10 08:00:00 UTC\");",
            testDataset, testTable, "orderId"));
    String dt = "2024-01-05 18:00:00 UTC";

    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readPseudoColumnsRuntimeFilteringApp,
            testDataset.toString(),
            testTable,
            ImmutableMap.of("scenario", "HOUR", "filter", "_PARTITIONTIME = '" + dt + "'"));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("rowCount").getAsInt()).isEqualTo(2);
    assertThat(result.get("firstId").getAsLong()).isEqualTo(101L);
    assertThat(result.get("secondId").getAsLong()).isEqualTo(102L);
  }

  @Test
  public void testDynamicPartitionPruningWithNativeTables() throws Exception {
    runDynamicPartitionPruningTest(TableKind.NATIVE, TableKind.NATIVE);
  }

  /**
   * Covers the size estimate of a BigLake managed dimension table, which Spark uses to decide
   * whether to broadcast it.
   */
  @Test
  public void testDynamicPartitionPruningWithBigLakeManagedDimensionTable() throws Exception {
    runDynamicPartitionPruningTest(TableKind.NATIVE, TableKind.BIGLAKE_MANAGED);
  }

  @Test
  public void testDynamicPartitionPruningWithBigLakeManagedTables() throws Exception {
    runDynamicPartitionPruningTest(TableKind.BIGLAKE_MANAGED, TableKind.BIGLAKE_MANAGED);
  }

  private void runDynamicPartitionPruningTest(TableKind factKind, TableKind dimKind)
      throws Exception {
    assumeTrue("requires SupportsRuntimeFiltering", supportsRuntimeFiltering());
    String factTable = testTable + "_fact";
    String dimTable = testTable + "_dim";
    List<String> bigLakeManagedTables = new ArrayList<>();
    try {
      createDynamicPartitionPruningFactTable(factTable, factKind, bigLakeManagedTables);
      createDynamicPartitionPruningDimensionTable(dimTable, dimKind, bigLakeManagedTables);

      JsonObject result =
          testRunner.run(
              ReadIntegrationTestBase::readDynamicPartitionPruningJoinApp,
              testDataset.toString(),
              testTable,
              ImmutableMap.of("factTable", factTable, "dimTable", dimTable));

      String dimSizeStr = result.get("dimSizeInBytes").getAsString();
      BigInteger dimSizeInBytes = new BigInteger(dimSizeStr);
      String diagnostics =
          String.format(
              "fact=%s, dim=%s, dimSizeInBytes=%s, executedPlan:%n%s",
              factKind, dimKind, dimSizeStr, result.get("executedPlan").getAsString());
      assertWithMessage(diagnostics).that(result.get("status").getAsString()).isEqualTo("success");
      assertWithMessage(diagnostics)
          .that(result.get("rowCount").getAsLong())
          .isEqualTo(DPP_EXPECTED_JOIN_ROWS);
      assertWithMessage("Expected a positive dimension size estimate. " + diagnostics)
          .that(dimSizeInBytes)
          .isGreaterThan(BigInteger.ZERO);
      assertWithMessage(
              "Expected a dimension size estimate below the broadcast threshold. " + diagnostics)
          .that(dimSizeInBytes)
          .isLessThan(BigInteger.valueOf(DPP_AUTO_BROADCAST_THRESHOLD_BYTES));
      assertWithMessage("Expected a broadcast hash join. " + diagnostics)
          .that(result.get("broadcastJoin").getAsBoolean())
          .isTrue();
      assertWithMessage(
              "Expected a dynamic partition pruning filter on the fact scan. " + diagnostics)
          .that(result.get("dynamicPruningApplied").getAsBoolean())
          .isTrue();
    } finally {
      // BigLake managed tables are dropped here, before cleanGcsObjects() removes their storage.
      for (String table : bigLakeManagedTables) {
        try {
          IntegrationTestUtils.runQuery(
              String.format("DROP TABLE IF EXISTS `%s.%s`", testDataset, table));
        } catch (RuntimeException e) {
          IntegrationTestUtils.logger.warn(
              "Failed to drop BigLake managed table {}.{}", testDataset, table, e);
        }
      }
    }
  }

  private void createDynamicPartitionPruningFactTable(
      String table, TableKind kind, List<String> bigLakeManagedTables) {
    String columns = "id INT64, date_sk INT64";
    if (kind == TableKind.NATIVE) {
      IntegrationTestUtils.runQuery(
          String.format(
              "CREATE TABLE `%s.%s` (%s) "
                  + "PARTITION BY RANGE_BUCKET(date_sk, GENERATE_ARRAY(1, %d, 1))",
              testDataset, table, columns, DPP_NUM_DATES + 1));
    } else {
      // BigLake managed tables are clustered rather than partitioned; the connector also applies
      // runtime filters on clustering columns.
      createBigLakeManagedTable(table, columns, "date_sk", bigLakeManagedTables);
    }
    IntegrationTestUtils.runQuery(
        String.format(
            "INSERT INTO `%s.%s` (id, date_sk) "
                + "SELECT id, MOD(id, %d) + 1 FROM UNNEST(GENERATE_ARRAY(1, %d)) AS id",
            testDataset, table, DPP_NUM_DATES, DPP_NUM_FACT_ROWS));
  }

  private void createDynamicPartitionPruningDimensionTable(
      String table, TableKind kind, List<String> bigLakeManagedTables) {
    String columns = "date_sk INT64, year INT64";
    if (kind == TableKind.NATIVE) {
      IntegrationTestUtils.runQuery(
          String.format("CREATE TABLE `%s.%s` (%s)", testDataset, table, columns));
    } else {
      createBigLakeManagedTable(table, columns, "date_sk", bigLakeManagedTables);
    }
    IntegrationTestUtils.runQuery(
        String.format(
            "INSERT INTO `%s.%s` (date_sk, year) "
                + "SELECT date_sk, 2000 + DIV(date_sk - 1, %d) "
                + "FROM UNNEST(GENERATE_ARRAY(1, %d)) AS date_sk",
            testDataset, table, DPP_DATES_PER_YEAR, DPP_NUM_DATES));
  }

  private void createBigLakeManagedTable(
      String table, String columns, String clusteringColumn, List<String> bigLakeManagedTables) {
    String storageUri =
        String.format("gs://%s/%s/%s", TestConstants.TEMPORARY_GCS_BUCKET, testTable, table);
    gcsObjectsToClean.add(storageUri);
    bigLakeManagedTables.add(table);
    IntegrationTestUtils.runQuery(
        String.format(
            "CREATE TABLE `%s.%s` (%s) CLUSTER BY %s WITH CONNECTION `%s` "
                + "OPTIONS (file_format = 'PARQUET', table_format = 'ICEBERG', "
                + "storage_uri = '%s')",
            testDataset,
            table,
            columns,
            clusteringColumn,
            toDdlConnectionId(TestConstants.BIGLAKE_CONNECTION_ID),
            storageUri));
  }

  /**
   * Converts a connection resource name ({@code projects/p/locations/l/connections/c}) to the
   * {@code p.l.c} form expected by the {@code WITH CONNECTION} DDL clause.
   */
  private static String toDdlConnectionId(String connectionId) {
    if (connectionId == null) {
      return null;
    }
    Matcher matcher = CONNECTION_RESOURCE_NAME.matcher(connectionId);
    if (matcher.matches()) {
      return String.format("%s.%s.%s", matcher.group(1), matcher.group(2), matcher.group(3));
    }
    return connectionId;
  }

  @Test
  public void testExecuteCommand() throws Exception {
    String sparkVersion = org.apache.spark.package$.MODULE$.SPARK_VERSION();
    assumeTrue(
        sparkVersion.startsWith("3.4")
            || sparkVersion.startsWith("3.5")
            || sparkVersion.startsWith("4."));
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readExecuteCommandApp,
            "",
            "",
            ImmutableMap.of(
                "query",
                String.format(
                    "CREATE TABLE %s.%s AS SELECT 1 AS `id`, 'foo' AS `name`",
                    testDataset.testDataset, testTable)));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isEqualTo(0L);

    Table table = bigQuery.getTable(testDataset.testDataset, testTable);
    assertThat(table).isNotNull();
    assertThat(table.getDefinition().getSchema().getFields()).hasSize(2);
  }

  @Test
  public void testReadDataTypes() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readDataTypesApp,
            testDataset.toString(),
            "",
            ImmutableMap.of("timestamp_ntz_type", String.valueOf(timeStampNTZType.isPresent())));
    assertThat(result.get("status").getAsString()).isEqualTo("success");
  }

  @Test
  public void testCustomAccessTokenProvider() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readCustomAccessTokenProviderApp, "", "", ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("count").getAsLong()).isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
  }

  @Test
  public void testAccessTokenProviderConfigOnly() throws Exception {
    String credentialsPath = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
    if (credentialsPath != null && !credentialsPath.isEmpty()) {
      JsonObject result =
          testRunner.run(
              ReadIntegrationTestBase::readAccessTokenProviderConfigOnlyApp,
              "",
              "",
              ImmutableMap.of());
      assertThat(result.get("status").getAsString()).isEqualTo("success");
      assertThat(result.get("count").getAsLong())
          .isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    }
  }

  @Test
  public void testRejectsNonAccessTokenProviderAndPolicyOverrides() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readRejectsNonAccessTokenProviderAndPolicyOverridesApp,
            "",
            "",
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("errorMessage").getAsString()).contains("does not implement");
  }

  @Test
  public void testEmptyProjectionFilterUsesStorageReadApiAndBlocksSqlInjection() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readEmptyProjectionFilterApp, "", "", ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    for (String format : Arrays.asList("ARROW", "AVRO")) {
      assertThat(result.get("nonOptimizedFullCount_" + format).getAsLong())
          .isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
      assertThat(result.get("filterOptionCount_" + format).getAsLong())
          .isEqualTo(result.get("expectedFilteredCount_" + format).getAsLong());
      assertThat(result.get("filterOptionCount_" + format).getAsLong()).isGreaterThan(0L);
    }
  }

  @Test
  public void testExplicitCredentialsOnlyIsolatesGlobalAuth() throws Exception {
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readExplicitCredentialsOnlyIsolatesGlobalAuthApp,
            "",
            "",
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    assertThat(result.get("isolatedCount").getAsLong())
        .isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    assertThat(result.get("accessTokenCount").getAsLong())
        .isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    if (result.has("credentialsFileCount")) {
      assertThat(result.get("credentialsFileCount").getAsLong())
          .isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    }
  }

  @Test
  public void testNumRowsBeforePruningMetric() throws Exception {
    String sparkVersion = org.apache.spark.package$.MODULE$.SPARK_VERSION();
    assumeTrue(
        !userProvidedSchemaAllowed
            && (sparkVersion.startsWith("3.4")
                || sparkVersion.startsWith("3.5")
                || sparkVersion.startsWith("4.")));
    JsonObject result =
        testRunner.run(
            ReadIntegrationTestBase::readNumRowsBeforePruningMetricApp,
            testDataset.toString(),
            "",
            ImmutableMap.of());
    assertThat(result.get("status").getAsString()).isEqualTo("success");
    JsonObject tableMetrics = result.getAsJsonObject("table");
    assertThat(tableMetrics.keySet())
        .containsAtLeast("numRowsBeforePruning", "rawInputRows", "numOutputRows");
    assertThat(tableMetrics.get("numRowsBeforePruning").getAsLong())
        .isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    assertThat(tableMetrics.get("rawInputRows").getAsLong())
        .isEqualTo(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    long numOutputRows = tableMetrics.get("numOutputRows").getAsLong();
    assertThat(numOutputRows).isGreaterThan(0L);
    assertThat(numOutputRows).isLessThan(TestConstants.SHAKESPEARE_TABLE_NUM_ROWS);
    JsonObject viewMetrics = result.getAsJsonObject("view");
    assertThat(viewMetrics.has("numRowsBeforePruning")).isFalse();
    assertThat(viewMetrics.has("rawInputRows")).isFalse();
  }
}
