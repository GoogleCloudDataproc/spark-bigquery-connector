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
package com.google.cloud.spark.bigquery;

import static com.google.cloud.spark.bigquery.SparkBigQueryConfig.BIGQUERY_JOB_LABEL_PREFIX;
import static com.google.cloud.spark.bigquery.SparkBigQueryConfig.BIGQUERY_TABLE_LABEL_PREFIX;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;

import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.QueryJobConfiguration.Priority;
import com.google.cloud.bigquery.RangePartitioning;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.bigquery.connector.common.ReadRowsChannelSelection;
import com.google.cloud.bigquery.connector.common.ReadRowsHelper;
import com.google.cloud.bigquery.connector.common.ReadSessionCreatorConfig;
import com.google.cloud.bigquery.storage.v1.ArrowSerializationOptions.CompressionCodec;
import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions.ResponseCompressionCodec;
import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.sql.internal.SQLConf;
import org.junit.Assert;
import org.junit.Test;

public class SparkBigQueryConfigTest {

  public static final int DEFAULT_PARALLELISM = 10;
  public static final String SPARK_VERSION = "2.4.0";
  private static ImmutableMap<String, String> build;
  ImmutableMap<String, String> defaultOptions = ImmutableMap.of("table", "dataset.table");
  // "project", "test_project"); // to remove the need for default project
  ImmutableMap<String, String> defaultGlobalOptions = ImmutableMap.of("spark.executor.cores", "1");

  @Test
  public void testSerializability() throws IOException {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options = new DataSourceOptions(defaultOptions);
    // test to make sure all members can be serialized.
    new ObjectOutputStream(new ByteArrayOutputStream())
        .writeObject(
            SparkBigQueryConfig.from(
                options.asMap(),
                ImmutableMap.of(),
                hadoopConfiguration,
                ImmutableMap.of(),
                DEFAULT_PARALLELISM,
                new SQLConf(),
                SPARK_VERSION,
                Optional.empty(), /* tableIsMandatory */
                true));
  }

  @Test
  public void testDefaults() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options = new DataSourceOptions(defaultOptions);
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            hadoopConfiguration,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);
    assertThat(config.getTableId()).isEqualTo(TableId.of("dataset", "table"));
    assertThat(config.getFilter()).isEqualTo(Optional.empty());
    assertThat(config.getSchema()).isEqualTo(Optional.empty());
    assertThat(config.getMaxParallelism()).isEqualTo(OptionalInt.empty());
    assertThat(config.getPreferredMinParallelism()).isEqualTo(OptionalInt.empty());
    assertThat(config.getTemporaryGcsBucket()).isEqualTo(Optional.empty());
    assertThat(config.getIntermediateFormat())
        .isEqualTo(SparkBigQueryConfig.DEFAULT_INTERMEDIATE_FORMAT);
    assertThat(config.getReadDataFormat()).isEqualTo(SparkBigQueryConfig.DEFAULT_READ_DATA_FORMAT);
    assertThat(config.getMaterializationProject()).isEqualTo(Optional.empty());
    assertThat(config.getMaterializationDataset()).isEqualTo(Optional.empty());
    assertThat(config.getPartitionField()).isEqualTo(Optional.empty());
    assertThat(config.getPartitionExpirationMs()).isEqualTo(OptionalLong.empty());
    assertThat(config.getPartitionRequireFilter()).isEqualTo(Optional.empty());
    assertThat(config.getPartitionType()).isEqualTo(Optional.empty());
    assertThat(config.getPartitionRange()).isEqualTo(Optional.empty());
    assertThat(config.getClusteredFields()).isEqualTo(Optional.empty());
    assertThat(config.getCreateDisposition()).isEqualTo(Optional.empty());
    assertThat(config.getLoadSchemaUpdateOptions()).isEqualTo(ImmutableList.of());
    assertThat(config.getMaxReadRowsRetries()).isEqualTo(3);
    assertThat(config.isUseAvroLogicalTypes()).isFalse();
    assertThat(config.getDecimalTargetTypes()).isEmpty();
    assertThat(config.getBigQueryClientConnectTimeout()).isEqualTo(60 * 1000);
    assertThat(config.getBigQueryClientReadTimeout()).isEqualTo(60 * 1000);
    assertThat(config.getBigQueryClientRetrySettings().getMaxAttempts()).isEqualTo(10);
    assertThat(config.getArrowCompressionCodec())
        .isEqualTo(CompressionCodec.COMPRESSION_UNSPECIFIED);
    assertThat(config.getResponseCompressionCodec())
        .isEqualTo(ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED);
    assertThat(config.getWriteMethod()).isEqualTo(SparkBigQueryConfig.WriteMethod.INDIRECT);
    assertThat(config.getMaxAppendRowsRequestBytes()).isEqualTo(19_000_000L);
    assertThat(config.getCacheExpirationTimeInMinutes())
        .isEqualTo(SparkBigQueryConfig.DEFAULT_CACHE_EXPIRATION_IN_MINUTES);
    assertThat(config.getTraceId().isPresent()).isTrue();
    assertThat(config.getTraceId().get().startsWith("Spark:traceApplicationName:"));
    assertThat(config.getBigQueryJobLabels()).isEmpty();
    assertThat(config.getEnableModeCheckForSchemaFields()).isTrue();
    assertThat(config.getQueryJobPriority()).isEqualTo(SparkBigQueryConfig.DEFAULT_JOB_PRIORITY);
    assertThat(config.getKmsKeyName()).isEqualTo(Optional.empty());
    assertThat(config.getAllowMapTypeConversion()).isTrue();
    assertThat(config.getBigQueryJobTimeoutInMinutes()).isEqualTo(6 * 60);
    assertThat(config.getGpn()).isEmpty();
    assertThat(config.getSnapshotTimeMillis()).isEmpty();
    assertThat(config.getReadRowsChannelSelection())
        .isEqualTo(ReadRowsChannelSelection.ROUND_ROBIN);
    assertThat(
            config
                .toReadSessionCreatorConfig()
                .toReadRowsHelperOptions()
                .getReadRowsChannelSelection())
        .isEqualTo(ReadRowsChannelSelection.ROUND_ROBIN);
  }

  @Test
  public void testConfigFromOptions() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.<String, String>builder()
                .put("table", "test_t")
                .put("dataset", "test_d")
                .put("project", "test_p")
                .put("filter", "test > 0")
                .put("parentProject", "test_pp")
                .put("maxParallelism", "99")
                .put("preferredMinParallelism", "10")
                .put("viewsEnabled", "true")
                .put("viewMaterializationProject", "vmp")
                .put("viewMaterializationDataset", "vmd")
                .put("materializationExpirationTimeInMinutes", "100")
                .put("readDataFormat", "ARROW")
                .put("optimizedEmptyProjection", "false")
                .put("createDisposition", "CREATE_NEVER")
                .put("temporaryGcsBucket", "some_bucket")
                .put("intermediateFormat", "ORC")
                .put("useAvroLogicalTypes", "true")
                .put("decimalTargetTypes", "NUMERIC,BIGNUMERIC")
                .put("partitionRequireFilter", "true")
                .put("partitionType", "HOUR")
                .put("partitionField", "some_field")
                .put("partitionExpirationMs", "999")
                .put("clusteredFields", "field1,field2")
                .put("allowFieldAddition", "true")
                .put("allowFieldRelaxation", "true")
                .put("httpConnectTimeout", "10000")
                .put("httpReadTimeout", "20000")
                .put("httpMaxRetry", "5")
                .put("arrowCompressionCodec", "ZSTD")
                .put("responseCompressionCodec", "RESPONSE_COMPRESSION_CODEC_LZ4")
                .put("writeMethod", "direct")
                .put("maxAppendRowsRequestBytes", "10000000")
                .put("cacheExpirationTimeInMinutes", "100")
                .put("traceJobId", "traceJobId")
                .put("traceApplicationName", "traceApplicationNameTest")
                .put("bigQueryJobLabel.foo", "bar")
                .put("enableModeCheckForSchemaFields", "false")
                .put("queryJobPriority", "batch")
                .put("destinationTableKmsKeyName", "some/key/name")
                .put("allowMapTypeConversion", "false")
                .put("bigQueryJobTimeoutInMinutes", "30")
                .put("GPN", "testUser")
                .put("snapshotTimeMillis", "123456789")
                .build());
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            hadoopConfiguration,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);
    assertThat(config.getTableId()).isEqualTo(TableId.of("test_p", "test_d", "test_t"));
    assertThat(config.getFilter()).isEqualTo(Optional.of("test > 0"));
    assertThat(config.getSchema()).isEqualTo(Optional.empty());
    assertThat(config.getMaxParallelism()).isEqualTo(OptionalInt.of(99));
    assertThat(config.getPreferredMinParallelism()).isEqualTo(OptionalInt.of(10));
    assertThat(config.getTemporaryGcsBucket()).isEqualTo(Optional.of("some_bucket"));
    assertThat(config.getIntermediateFormat())
        .isEqualTo(SparkBigQueryConfig.IntermediateFormat.ORC);
    assertThat(config.getReadDataFormat()).isEqualTo(DataFormat.ARROW);
    assertThat(config.getMaterializationProject()).isEqualTo(Optional.of("vmp"));
    assertThat(config.getMaterializationDataset()).isEqualTo(Optional.of("vmd"));
    assertThat(config.getMaterializationExpirationTimeInMinutes()).isEqualTo(100);
    assertThat(config.getPartitionType()).isEqualTo(Optional.of(TimePartitioning.Type.HOUR));
    assertThat(config.getPartitionField()).isEqualTo(Optional.of("some_field"));
    assertThat(config.getPartitionExpirationMs()).isEqualTo(OptionalLong.of(999));
    assertThat(config.getPartitionRequireFilter()).isEqualTo(Optional.of(true));
    assertThat(config.getClusteredFields().get()).isEqualTo(ImmutableList.of("field1", "field2"));
    assertThat(config.getCreateDisposition())
        .isEqualTo(Optional.of(JobInfo.CreateDisposition.CREATE_NEVER));
    assertThat(config.getLoadSchemaUpdateOptions())
        .isEqualTo(
            ImmutableList.of(
                JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
                JobInfo.SchemaUpdateOption.ALLOW_FIELD_RELAXATION));
    assertThat(config.getMaxReadRowsRetries()).isEqualTo(3);
    assertThat(config.isUseAvroLogicalTypes()).isTrue();
    assertThat(config.getDecimalTargetTypes()).isEqualTo(ImmutableList.of("NUMERIC", "BIGNUMERIC"));
    assertThat(config.getBigQueryClientConnectTimeout()).isEqualTo(10000);
    assertThat(config.getBigQueryClientReadTimeout()).isEqualTo(20000);
    assertThat(config.getBigQueryClientRetrySettings().getMaxAttempts()).isEqualTo(5);
    assertThat(config.getArrowCompressionCodec()).isEqualTo(CompressionCodec.ZSTD);
    assertThat(config.getResponseCompressionCodec())
        .isEqualTo(ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4);
    assertThat(config.getWriteMethod()).isEqualTo(SparkBigQueryConfig.WriteMethod.DIRECT);
    assertThat(config.getMaxAppendRowsRequestBytes()).isEqualTo(10_000_000L);
    assertThat(config.getCacheExpirationTimeInMinutes()).isEqualTo(100);
    assertThat(config.getTraceId())
        .isEqualTo(Optional.of("Spark:traceApplicationNameTest:traceJobId"));
    assertThat(config.getBigQueryJobLabels()).hasSize(1);
    assertThat(config.getBigQueryJobLabels()).containsEntry("foo", "bar");
    assertThat(config.getEnableModeCheckForSchemaFields()).isFalse();
    assertThat(config.getQueryJobPriority()).isEqualTo(Priority.valueOf("BATCH"));
    assertThat(config.getKmsKeyName()).isEqualTo(Optional.of("some/key/name"));
    assertThat(config.getAllowMapTypeConversion()).isFalse();
    assertThat(config.getBigQueryJobTimeoutInMinutes()).isEqualTo(30);
    assertThat(config.getGpn().get()).isEqualTo("testUser");
    assertThat(config.getSnapshotTimeMillis()).hasValue(123456789L);
    BigQueryUtil.verifySerialization(config);
  }

  @Test
  public void testConfigFromOptions_rangePartitioning() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.<String, String>builder()
                .put("table", "test_t")
                .put("dataset", "test_d")
                .put("project", "test_p")
                .put("partitionRangeStart", "1")
                .put("partitionRangeEnd", "20")
                .put("partitionRangeInterval", "2")
                .put("partitionField", "some_field")
                .build());
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            hadoopConfiguration,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);
    RangePartitioning.Range expectedRange =
        RangePartitioning.Range.newBuilder().setStart(1L).setEnd(20L).setInterval(2L).build();
    assertThat(config.getTableId()).isEqualTo(TableId.of("test_p", "test_d", "test_t"));
    assertThat(config.getPartitionRange()).isEqualTo(Optional.of(expectedRange));
    assertThat(config.getPartitionField()).isEqualTo(Optional.of("some_field"));
  }

  @Test
  public void testCacheExpirationSetToZero() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.<String, String>builder()
                .put("table", "test_t")
                .put("dataset", "test_d")
                .put("project", "test_p")
                .put("cacheExpirationTimeInMinutes", "0")
                .build());
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            hadoopConfiguration,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);
    assertThat(config.getCacheExpirationTimeInMinutes()).isEqualTo(0);
  }

  @Test
  public void testCacheExpirationSetToNegative() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.<String, String>builder()
                .put("table", "test_t")
                .put("dataset", "test_d")
                .put("project", "test_p")
                .put("cacheExpirationTimeInMinutes", "-1")
                .build());

    IllegalArgumentException exception =
        Assert.assertThrows(
            IllegalArgumentException.class,
            () ->
                SparkBigQueryConfig.from(
                    options.asMap(),
                    defaultGlobalOptions,
                    hadoopConfiguration,
                    ImmutableMap.of(),
                    DEFAULT_PARALLELISM,
                    new SQLConf(),
                    SPARK_VERSION,
                    Optional.empty(), /* tableIsMandatory */
                    true));

    assertThat(exception)
        .hasMessageThat()
        .contains(
            "cacheExpirationTimeInMinutes must have a positive value, the configured value is -1");
  }

  @Test
  public void testInvalidCompressionCodec() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.<String, String>builder()
                .put("table", "test_t")
                .put("dataset", "test_d")
                .put("project", "test_p")
                .put("arrowCompressionCodec", "randomCompression")
                .put("responseCompressionCodec", "randomCompression")
                .build());

    IllegalArgumentException exception =
        Assert.assertThrows(
            IllegalArgumentException.class,
            () ->
                SparkBigQueryConfig.from(
                    options.asMap(),
                    defaultGlobalOptions,
                    hadoopConfiguration,
                    ImmutableMap.of(),
                    DEFAULT_PARALLELISM,
                    new SQLConf(),
                    SPARK_VERSION,
                    Optional.empty(), /* tableIsMandatory */
                    true));

    assertThat(exception)
        .hasMessageThat()
        .contains(
            "Compression codec 'RANDOMCOMPRESSION' for Arrow is not supported."
                + " Supported formats are "
                + Arrays.toString(CompressionCodec.values()));
  }

  @Test
  public void testReadRowsChannelSelectionIsCaseInsensitive() {
    for (String value : ImmutableList.of("least_loaded", "LEAST_LOADED", "Least_Loaded")) {
      SparkBigQueryConfig config =
          SparkBigQueryConfig.from(
              ImmutableMap.of("table", "dataset.table", "readRowsChannelSelection", value),
              defaultGlobalOptions,
              new Configuration(),
              ImmutableMap.of(),
              DEFAULT_PARALLELISM,
              new SQLConf(),
              SPARK_VERSION,
              Optional.empty(), /* tableIsMandatory */
              true);

      assertWithMessage(value)
          .that(config.getReadRowsChannelSelection())
          .isEqualTo(ReadRowsChannelSelection.LEAST_LOADED);
      ReadSessionCreatorConfig readSessionCreatorConfig = config.toReadSessionCreatorConfig();
      assertWithMessage(value)
          .that(readSessionCreatorConfig.getReadRowsChannelSelection())
          .isEqualTo(ReadRowsChannelSelection.LEAST_LOADED);
      // The options are sent to the executors.
      ReadRowsHelper.Options readRowsHelperOptions =
          BigQueryUtil.verifySerialization(readSessionCreatorConfig.toReadRowsHelperOptions());
      assertWithMessage(value)
          .that(readRowsHelperOptions.getReadRowsChannelSelection())
          .isEqualTo(ReadRowsChannelSelection.LEAST_LOADED);
    }
  }

  @Test
  public void testReadRowsChannelSelectionFromGlobalOptions() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            defaultOptions,
            ImmutableMap.<String, String>builder()
                .put("spark.datasource.bigquery.readRowsChannelSelection", "least_loaded")
                .putAll(defaultGlobalOptions)
                .build(),
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);

    assertThat(config.getReadRowsChannelSelection())
        .isEqualTo(ReadRowsChannelSelection.LEAST_LOADED);
  }

  @Test
  public void testReadRowsChannelSelectionRoundRobin() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table", "readRowsChannelSelection", "round_robin"),
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);

    assertThat(config.getReadRowsChannelSelection())
        .isEqualTo(ReadRowsChannelSelection.ROUND_ROBIN);
    assertThat(config.toReadSessionCreatorConfig().getReadRowsChannelSelection())
        .isEqualTo(ReadRowsChannelSelection.ROUND_ROBIN);
  }

  @Test
  public void testInvalidReadRowsChannelSelection() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SparkBigQueryConfig.from(
                    ImmutableMap.of("table", "dataset.table", "readRowsChannelSelection", "random"),
                    defaultGlobalOptions,
                    new Configuration(),
                    ImmutableMap.of(),
                    DEFAULT_PARALLELISM,
                    new SQLConf(),
                    SPARK_VERSION,
                    Optional.empty(), /* tableIsMandatory */
                    true));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "ReadRows channel selection 'RANDOM' is not supported."
                + " Supported values are [ROUND_ROBIN, LEAST_LOADED]");
  }

  @Test
  public void testConfigFromGlobalOptions() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.<String, String>builder().put("table", "dataset.table").build());
    ImmutableMap<String, String> globalOptions =
        ImmutableMap.<String, String>builder()
            .put("viewsEnabled", "true")
            .put("spark.datasource.bigquery.temporaryGcsBucket", "bucket")
            .put("bigQueryStorageGrpcEndpoint", "bqsge")
            .put("bigQueryHttpEndpoint", "bqhe")
            .put("bqEncodedCreateReadSessionRequest", "ec")
            .put("writeMethod", "direct")
            .putAll(defaultGlobalOptions)
            .build();
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            globalOptions,
            hadoopConfiguration,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);

    assertThat(config.isViewsEnabled()).isTrue();
    assertThat(config.getTemporaryGcsBucket()).isEqualTo(Optional.of("bucket"));
    assertThat(config.toReadSessionCreatorConfig().getBigQueryStorageGrpcEndpoint().get())
        .isEqualTo("bqsge");
    assertThat(config.toReadSessionCreatorConfig().getBigQueryHttpEndpoint().get())
        .isEqualTo("bqhe");
    assertThat(config.toReadSessionCreatorConfig().getRequestEncodedBase().get()).isEqualTo("ec");
    assertThat(config.getWriteMethod()).isEqualTo(SparkBigQueryConfig.WriteMethod.DIRECT);
  }

  @Test
  public void testGetTableIdWithoutThePartition_PartitionExists() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.of("table", "dataset.table", "datePartition", "20201010"));
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            hadoopConfiguration,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);

    assertThat(config.getTableId().getTable()).isEqualTo("table$20201010");
    assertThat(config.getTableIdWithoutThePartition().getTable()).isEqualTo("table");
    assertThat(config.getTableIdWithoutThePartition().getDataset())
        .isEqualTo(config.getTableId().getDataset());
    assertThat(config.getTableIdWithoutThePartition().getProject())
        .isEqualTo(config.getTableId().getProject());
  }

  @Test
  public void testGetTableIdWithoutThePartition_PartitionMissing() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options = new DataSourceOptions(defaultOptions);
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            hadoopConfiguration,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);

    assertThat(config.getTableIdWithoutThePartition().getTable())
        .isEqualTo(config.getTableId().getTable());
    assertThat(config.getTableIdWithoutThePartition().getDataset())
        .isEqualTo(config.getTableId().getDataset());
    assertThat(config.getTableIdWithoutThePartition().getProject())
        .isEqualTo(config.getTableId().getProject());
  }

  @Test
  public void testQueryMatching() {
    assertThat(SparkBigQueryConfig.isQuery("table")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("dataset.table")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("project.dataset.table")).isFalse();

    assertThat(SparkBigQueryConfig.isQuery("select a,b from table")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("SELECT\n a,b\nfrom table")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("SELECT\ta,b from table")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("WITH bar AS (SELECT * FROM foo)\nSELECT * FROM bar"))
        .isTrue();
    assertThat(SparkBigQueryConfig.isQuery("select--comment\n* from table")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("select col1 -- comment\nfrom table")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("select col1 from table -- comment")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("# a comment\nSELECT * from a\nLIMIT 10")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("SELECT\n*\nfrom\ntable")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("SELECT\t*\tfrom\ttable")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("SELECT(COUNT(*))FROM`project.dataset.table`")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("select'asdf'")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("SELECT/**/*/**/FROM/**/table")).isTrue();
  }

  @Test
  public void testQueryMatchingWithSpacedTables() {
    assertThat(SparkBigQueryConfig.isQuery("my table")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("dataset.my table")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("project.dataset.my table")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("project.my dataset.my table")).isFalse();

    assertThat(SparkBigQueryConfig.isQuery("`project.dataset.my table`")).isFalse();

    assertThat(SparkBigQueryConfig.isQuery("dataset.table_from_somewhere")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("dataset.show_all_unions")).isFalse();

    assertThat(SparkBigQueryConfig.isQuery("from")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("where")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("dataset.from")).isFalse();

    assertThat(SparkBigQueryConfig.isQuery("select * from `dataset.my table`")).isTrue();
    assertThat(
            SparkBigQueryConfig.isQuery(
                "select field from `project.dataset.my table` where id > 10"))
        .isTrue();
    assertThat(
            SparkBigQueryConfig.isQuery(
                "WITH subset AS (SELECT * FROM `dataset.my table`)\nSELECT * FROM subset"))
        .isTrue();

    assertThat(SparkBigQueryConfig.isQuery("/* Query for marketing */ SELECT * FROM my_table"))
        .isTrue();
    assertThat(SparkBigQueryConfig.isQuery("\n-- Query for marketing\nSELECT * FROM my_table"))
        .isTrue();

    assertThat(SparkBigQueryConfig.isQuery("orders from 2023")).isTrue();
    assertThat(SparkBigQueryConfig.isQuery("`orders from 2023`")).isFalse();
    assertThat(SparkBigQueryConfig.isQuery("`my_project.my_dataset.sales group by product`"))
        .isFalse();
  }

  @Test
  public void testJobLabelOverride() {
    ImmutableMap<String, String> globalOptions =
        ImmutableMap.<String, String>builder()
            .put("bigQueryJobLabel.foo", "1")
            .put("bigQueryJobLabel.bar", "1")
            .putAll(defaultGlobalOptions)
            .build();
    ImmutableMap<String, String> options =
        ImmutableMap.<String, String>builder()
            .put("bigQueryJobLabel.foo", "2")
            .put("bigQueryJobLabel.baz", "2")
            .build();
    Map<String, String> labels =
        SparkBigQueryConfig.parseBigQueryLabels(globalOptions, options, BIGQUERY_JOB_LABEL_PREFIX);
    assertThat(labels).hasSize(3);
    assertThat(labels).containsEntry("foo", "2");
    assertThat(labels).containsEntry("bar", "1");
    assertThat(labels).containsEntry("baz", "2");
  }

  @Test
  public void testTableLabelOverride() {
    ImmutableMap<String, String> globalOptions =
        ImmutableMap.<String, String>builder()
            .put("bigQueryTableLabel.foo", "1")
            .put("bigQueryTableLabel.bar", "1")
            .putAll(defaultGlobalOptions)
            .build();
    ImmutableMap<String, String> options =
        ImmutableMap.<String, String>builder()
            .put("bigQueryTableLabel.foo", "2")
            .put("bigQueryTableLabel.baz", "2")
            .build();
    Map<String, String> labels =
        SparkBigQueryConfig.parseBigQueryLabels(
            globalOptions, options, BIGQUERY_TABLE_LABEL_PREFIX);
    assertThat(labels).hasSize(3);
    assertThat(labels).containsEntry("foo", "2");
    assertThat(labels).containsEntry("bar", "1");
    assertThat(labels).containsEntry("baz", "2");
  }

  @Test
  public void testCustomDefaults() {
    Configuration hadoopConfiguration = new Configuration();
    DataSourceOptions options = new DataSourceOptions(defaultOptions);
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            hadoopConfiguration,
            ImmutableMap.of("writeMethod", "INDIRECT"),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(), /* tableIsMandatory */
            true);

    assertThat(config.getWriteMethod()).isEqualTo(SparkBigQueryConfig.WriteMethod.INDIRECT);
  }

  // ported from SparkBigQueryConfigSuite.scala

  static Configuration hadoopConfiguration = new Configuration();

  static {
    hadoopConfiguration.set(
        SparkBigQueryConfig.GCS_CONFIG_CREDENTIALS_FILE_PROPERTY, "hadoop_cfile");
    hadoopConfiguration.set(SparkBigQueryConfig.GCS_CONFIG_PROJECT_ID_PROPERTY, "hadoop_project");
  }

  static ImmutableMap<String, String> parameters = ImmutableMap.of("table", "dataset.table");
  static ImmutableMap<String, String> emptyMap = ImmutableMap.of();
  static String sparkVersion = "2.4.0";

  private static Map<String, String> asDataSourceOptionsMap(Map<String, String> map) {
    Map<String, String> result = new HashMap<>();
    result.putAll(map);
    for (Map.Entry<String, String> entry : map.entrySet()) {
      result.put(entry.getKey().toLowerCase(Locale.US), entry.getValue());
    }
    return ImmutableMap.copyOf(result);
  }

  private Map<String, String> withParameter(String key, String value) {
    return ImmutableMap.<String, String>builder().putAll(parameters).put(key, value).build();
  }

  private Map<String, String> withParameters(
      String key1, String value1, String key2, String value2) {
    return ImmutableMap.<String, String>builder()
        .putAll(parameters)
        .put(key1, value1)
        .put(key2, value2)
        .build();
  }

  @Test
  public void testTakingCredentialsFileFromGcsHadoopConfig() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            defaultGlobalOptions, // allConf
            hadoopConfiguration,
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getCredentialsFile()).isEqualTo(Optional.of("hadoop_cfile"));
  }

  @Test
  public void testTakingCredentialsFilefromTheProperties() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("credentialsFile", "cfile")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getCredentialsFile()).isEqualTo(Optional.of("cfile"));
  }

  @Test
  public void testNoCredentialsFileIsProvided() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getCredentialsFile().isPresent()).isFalse();
  }

  @Test
  public void testTakingProjectIdFromGcsHadoopConfig() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            defaultGlobalOptions, // allConf
            hadoopConfiguration,
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTableId().getProject()).isEqualTo("hadoop_project");
  }

  @Test
  public void testTakingProjectIdFromTheProperties() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("project", "pid")),
            defaultGlobalOptions, // allConf
            hadoopConfiguration,
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTableId().getProject()).isEqualTo("pid");
  }

  @Test
  public void testNoProjectIdIsProvided() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTableId().getProject()).isNull();
  }

  @Test
  public void testInvalidDataFormat() {
    try {
      SparkBigQueryConfig.from(
          asDataSourceOptionsMap(withParameter("readDataFormat", "abc")),
          defaultGlobalOptions, // allConf
          new Configuration(),
          emptyMap, // customDefaults
          1,
          new SQLConf(),
          sparkVersion,
          /* schema */ Optional.empty(),
          /* tableIsMandatory */ true);
      fail("Should throw Exception");
    } catch (Exception e) {
      assertThat(e.getMessage())
          .isEqualTo("Data read format 'ABC' is not supported. Supported formats are 'ARROW,AVRO'");
    }
  }

  @Test
  public void testDataFormatNoValueIsSet() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getReadDataFormat()).isEqualTo(DataFormat.ARROW);
  }

  @Test
  public void testSetReadDataFormatAsAvro() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("readDataFormat", "Avro")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getReadDataFormat()).isEqualTo(DataFormat.AVRO);
  }

  @Test
  public void testGetAnyOptionWithFallbackOnlyNewConfigExist() {

    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("materializationProject", "foo")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaterializationProject()).isEqualTo(Optional.of("foo"));
  }

  @Test
  public void testKmsKeyPropagationToReadTableOptions() {
    String kmsKeyName = "projects/p/locations/l/keyRings/k/cryptoKeys/c";
    DataSourceOptions options =
        new DataSourceOptions(
            ImmutableMap.of("table", "dataset.table", "destinationTableKmsKeyName", kmsKeyName));
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            options.asMap(),
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);

    assertThat(config.getKmsKeyName()).isEqualTo(Optional.of(kmsKeyName));
    assertThat(config.toReadTableOptions().getKmsKeyName()).isEqualTo(Optional.of(kmsKeyName));
  }

  @Test
  public void testGetAnyOptionWithFallbackBothConfigsExist() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(
                withParameters(
                    "materializationProject", "foo", "viewMaterializationProject", "bar")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaterializationProject()).isEqualTo(Optional.of("foo"));
  }

  @Test
  public void testGetAnyOptionWithFallbackOnlyFallbackExists() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("viewMaterializationProject", "bar")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaterializationProject()).isEqualTo(Optional.of("bar"));
  }

  @Test
  public void testGetAnyOptionWithFallbackNoConfigExists() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaterializationProject()).isEqualTo(Optional.empty());
  }

  @Test
  public void testMaxParallelismOnlyNewConfigExist() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("maxParallelism", "3")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaxParallelism()).isEqualTo(OptionalInt.of(3));
  }

  @Test
  public void testMaxParallelismBothConfigsExist() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameters("maxParallelism", "3", "parallelism", "10")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaxParallelism()).isEqualTo(OptionalInt.of(3));
  }

  @Test
  public void testMaxParallelismOnlyOldConfigExists() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("parallelism", "10")),
            defaultGlobalOptions, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaxParallelism()).isEqualTo(OptionalInt.of(10));
  }

  @Test
  public void testMaxParallelismNoConfigExists() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getMaxParallelism()).isEqualTo(OptionalInt.empty());
  }

  @Test
  public void testLoadSchemaUpdateOptionAllowFieldAddition() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("allowFieldAddition", "true")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getLoadSchemaUpdateOptions())
        .contains(JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION);
  }

  @Test
  public void testLoadSchemaUpdateOptionAllowFieldRelaxation() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("allowFieldRelaxation", "true")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getLoadSchemaUpdateOptions())
        .contains(JobInfo.SchemaUpdateOption.ALLOW_FIELD_RELAXATION);
  }

  @Test
  public void testLoadSchemaUpdateOptionBoth() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(
                withParameters("allowFieldAddition", "true", "allowFieldRelaxation", "true")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getLoadSchemaUpdateOptions())
        .containsAtLeast(
            JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
            JobInfo.SchemaUpdateOption.ALLOW_FIELD_RELAXATION);
  }

  @Test
  public void testLoadSchemaUpdateOptionNone() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(parameters),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getLoadSchemaUpdateOptions()).isEmpty();
  }

  @Test
  public void testNormalizeAllConf() {
    Map<String, String> originalConf =
        ImmutableMap.of(
            "key1", "val1",
            "spark.datasource.bigquery.key2", "val2",
            "key3", "val3",
            "spark.datasource.bigquery.key3", "external val3");
    Map<String, String> normalizedConf = SparkBigQueryConfig.normalizeConf(originalConf);

    assertThat(normalizedConf.get("key1")).isEqualTo("val1");
    assertThat(normalizedConf.get("key2")).isEqualTo("val2");
    assertThat(normalizedConf.get("key3")).isEqualTo("external val3");
  }

  @Test
  public void testSetPersistentGcsPath() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("persistentGcsPath", "/persistent/path")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getPersistentGcsPath()).isEqualTo(Optional.of("/persistent/path"));
  }

  @Test
  public void testSetPersistentGcsBucket() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("persistentGcsBucket", "foo")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getPersistentGcsBucket()).isEqualTo(Optional.of("foo"));
  }

  @Test
  public void testSetPersistentGcsBucketWithPrefix() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("persistentGcsBucket", "gs://foo")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getPersistentGcsBucket()).isEqualTo(Optional.of("foo"));
  }

  @Test
  public void testSetTemporaryGcsBucket() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("temporaryGcsBucket", "foo")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTemporaryGcsBucket()).isEqualTo(Optional.of("foo"));
  }

  @Test
  public void testSetTemporaryGcsBucketWithPrefix() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("temporaryGcsBucket", "gs://foo")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTemporaryGcsBucket()).isEqualTo(Optional.of("foo"));
  }

  @Test
  public void testBqChannelPoolSize() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("bqChannelPoolSize", "4")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults,
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getChannelPoolSize()).isEqualTo(4);
  }

  @Test
  public void testBqFlowControWindow() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("bqFlowControlWindowBytes", "12345")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getFlowControlWindowBytes()).isEqualTo(Optional.of(12345));
  }

  @Test
  public void testBadCredentials() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(
                withParameter(
                    "credentials",
                    Base64.getEncoder().encodeToString("{}".getBytes(StandardCharsets.UTF_8)))),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);

    Exception e = assertThrows(Exception.class, () -> config.createCredentials());
    assertThat(e.getMessage()).contains("Failed to create Credentials from key");
  }

  @Test
  public void testImpersonationGlobal() {
    String sa = "abc@example.iam.gserviceaccount.com";
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("gcpImpersonationServiceAccount", sa)),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);

    ImpersonatedCredentials credentials = (ImpersonatedCredentials) config.createCredentials();
    assertThat(credentials.getAccount()).isEqualTo(sa);
  }

  @Test
  public void testImpersonationGlobalForUser() {
    String user = "bob";
    String sa = "bob@example.iam.gserviceaccount.com";
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
    ugi.doAs(
        (java.security.PrivilegedAction<Void>)
            () -> {
              SparkBigQueryConfig config =
                  SparkBigQueryConfig.from(
                      asDataSourceOptionsMap(
                          withParameter("gcpImpersonationServiceAccountForUser." + user, sa)),
                      emptyMap, // allConf
                      new Configuration(),
                      emptyMap, // customDefaults
                      1,
                      new SQLConf(),
                      sparkVersion,
                      /* schema */ Optional.empty(),
                      /* tableIsMandatory */ true);

              ImpersonatedCredentials credentials =
                  (ImpersonatedCredentials) config.createCredentials();
              assertThat(credentials.getAccount()).isEqualTo(sa);
              return null;
            });
  }

  @Test
  public void testImpersonationGlobalForGroup() {
    String user = "bob";
    String[] groups = new String[] {"datascience"};
    String sa = "datascience-team@example.iam.gserviceaccount.com";
    UserGroupInformation ugi = UserGroupInformation.createUserForTesting(user, groups);
    ugi.doAs(
        (java.security.PrivilegedAction<Void>)
            () -> {
              SparkBigQueryConfig config =
                  SparkBigQueryConfig.from(
                      asDataSourceOptionsMap(
                          withParameter("gcpImpersonationServiceAccountForGroup." + groups[0], sa)),
                      emptyMap, // allConf
                      new Configuration(),
                      emptyMap, // customDefaults
                      1,
                      new SQLConf(),
                      sparkVersion,
                      /* schema */ Optional.empty(),
                      /* tableIsMandatory */ true);

              ImpersonatedCredentials credentials =
                  (ImpersonatedCredentials) config.createCredentials();
              assertThat(credentials.getAccount()).isEqualTo(sa);
              return null;
            });
  }

  @Test
  public void testImpersonationForUserFromSparkConf() {
    String user = "Alice";
    String sa = "alice@example.iam.gserviceaccount.com";
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("parentProject", "test-project")),
            ImmutableMap.of(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser." + user, sa),
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);

    assertThat(config.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of(user, sa));
  }

  @Test
  public void testImpersonationForGroupFromSparkConf() {
    String group = "DataScience";
    String sa = "datascience-team@example.iam.gserviceaccount.com";
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("parentProject", "test-project")),
            ImmutableMap.of(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup." + group, sa),
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);

    assertThat(config.getImpersonationServiceAccountsForGroups())
        .hasValue(ImmutableMap.of(group, sa));
  }

  @Test
  public void testImpersonationForUserOptionOverridesSparkConf() {
    String user = "bob";
    String globalSa = "bob-global@example.iam.gserviceaccount.com";
    String optionSa = "bob-option@example.iam.gserviceaccount.com";
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(
                withParameters(
                    "parentProject",
                    "test-project",
                    "gcpImpersonationServiceAccountForUser." + user,
                    optionSa)),
            ImmutableMap.of(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser." + user,
                globalSa),
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);

    assertThat(config.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of(user, optionSa));
  }

  @Test
  public void testImpersonationForUserPrefixedSparkConfOverridesUnprefixed() {
    String user = "user1";
    String unprefixedSa = "unprefixed@example.iam.gserviceaccount.com";
    String prefixedSa = "prefixed@example.iam.gserviceaccount.com";
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("parentProject", "test-project")),
            ImmutableMap.of(
                "gcpimpersonationserviceaccountforuser." + user,
                unprefixedSa,
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser." + user,
                prefixedSa),
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);

    assertThat(config.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of(user, prefixedSa));
  }

  @Test
  public void testMissingAvroMessage() {
    Exception cause = new Exception("test");
    IllegalStateException before24 =
        SparkBigQueryConfig.IntermediateFormat.missingAvroException("2.3.5", cause);
    assertThat(before24.getMessage()).contains("com.databricks:spark-avro_2.11:4.0.0");
    IllegalStateException after24 =
        SparkBigQueryConfig.IntermediateFormat.missingAvroException("2.4.8", cause);
    assertThat(after24.getMessage()).contains("org.apache.spark:spark-avro_2.13:2.4.8");
  }

  @Test
  public void testEnableListInferenceWithDefaultIntermediateFormat() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("enableListInference", "true")),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getIntermediateFormat())
        .isEqualTo(SparkBigQueryConfig.IntermediateFormat.PARQUET_LIST_INFERENCE_ENABLED);
  }

  @Test
  public void testSystemBucketAsDefaultTemporaryGcsBucket() {
    Configuration hadoopConfiguration = new Configuration();
    hadoopConfiguration.set("fs.gs.system.bucket", "foo");
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(defaultOptions),
            emptyMap, // allConf
            hadoopConfiguration,
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTemporaryGcsBucket()).hasValue("foo");
  }

  @Test
  public void testSystemBucketNotUsedWhenPersistentGcsBucketIsSet() {
    Configuration conf = new Configuration();
    conf.set("fs.gs.system.bucket", "system-bucket");
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(withParameter("persistentGcsBucket", "persistent-bucket")),
            emptyMap, // allConf
            conf,
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getPersistentGcsBucket()).hasValue("persistent-bucket");
    assertThat(config.getTemporaryGcsBucket()).isEmpty();
  }

  @Test
  public void testSystemBucketWithGsPrefixStripped() {
    Configuration conf = new Configuration();
    conf.set("fs.gs.system.bucket", "gs://system-bucket");
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(defaultOptions),
            emptyMap, // allConf
            conf,
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTemporaryGcsBucket()).hasValue("system-bucket");
  }

  @Test
  public void testLoadFromQueryConfig() {
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(
                ImmutableMap.of( //
                    "query", "SELECT * FROM foo", //
                    "materializationDataset", "materializationDataset" //
                    )),
            emptyMap, // allConf
            new Configuration(),
            emptyMap, // customDefaults
            1,
            new SQLConf(),
            sparkVersion,
            /* schema */ Optional.empty(),
            /* tableIsMandatory */ true);
    assertThat(config.getTableId()).isNotNull();
    assertThat(config.getTableId().getTable()).isEqualTo("QUERY");
  }

  @Test
  public void testCatalogProjectId() {
    Map<String, String> optionsWithProject = new HashMap<>();
    optionsWithProject.put("projectId", "my-catalog-project");
    optionsWithProject.put("table", "dataset.table");

    SparkBigQueryConfig configWithProject =
        SparkBigQueryConfig.from(
            optionsWithProject,
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);

    assertThat(configWithProject.getCatalogProjectId()).hasValue("my-catalog-project");

    SparkBigQueryConfig configWithoutProject =
        SparkBigQueryConfig.from(
            defaultOptions,
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);

    assertThat(configWithoutProject.getCatalogProjectId()).isEmpty();
  }

  @Test
  public void testCatalogLocation() {
    Map<String, String> optionsWithLocation = new HashMap<>();
    optionsWithLocation.put("bigquery_location", "US");
    optionsWithLocation.put("table", "dataset.table");

    SparkBigQueryConfig configWithLocation =
        SparkBigQueryConfig.from(
            optionsWithLocation,
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);

    assertThat(configWithLocation.getCatalogLocation()).hasValue("US");

    SparkBigQueryConfig configWithoutLocation =
        SparkBigQueryConfig.from(
            defaultOptions,
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);

    assertThat(configWithoutLocation.getCatalogLocation()).isEmpty();
  }

  @Test
  public void testCatalogProjectIdAndLocation() {
    Map<String, String> optionsWithProjectAndLocation = new HashMap<>();
    optionsWithProjectAndLocation.put("projectId", "my-catalog-project");
    optionsWithProjectAndLocation.put("bigquery_location", "EU");
    optionsWithProjectAndLocation.put("table", "dataset.table");

    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            optionsWithProjectAndLocation,
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);

    assertThat(config.getCatalogProjectId()).hasValue("my-catalog-project");
    assertThat(config.getCatalogLocation()).hasValue("EU");
  }

  @Test
  public void testAccessTokenProviderAllowlistParsingAndSerializability() throws IOException {
    // Unset -> Optional.empty() (unrestricted by default)
    SparkBigQueryConfig defaultConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            ImmutableMap.of(),
            ImmutableMap.of(),
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(defaultConfig.getAllowedAccessTokenProviders()).isEmpty();

    // Explicitly empty -> Optional.of(emptySet) (deny all)
    ImmutableMap<String, String> emptyAllowlistConf =
        ImmutableMap.of("spark.datasource.bigquery.gcpAccessTokenProviderAllowlist", "   ");
    SparkBigQueryConfig denyAllConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            emptyAllowlistConf,
            emptyAllowlistConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(denyAllConfig.getAllowedAccessTokenProviders()).hasValue(ImmutableSet.of());

    // Populated CSV with nested class
    ImmutableMap<String, String> allowlistConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.gcpAccessTokenProviderAllowlist",
            " com.example.ProviderA , com.example.Outer$InnerProvider ");
    SparkBigQueryConfig allowlistConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            allowlistConf,
            allowlistConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(allowlistConfig.getAllowedAccessTokenProviders())
        .hasValue(ImmutableSet.of("com.example.ProviderA", "com.example.Outer$InnerProvider"));

    // Must survive full serialization round-trip when allowlist is populated
    SparkBigQueryConfig deserialized = BigQueryUtil.verifySerialization(allowlistConfig);
    assertThat(deserialized.getAllowedAccessTokenProviders())
        .hasValue(ImmutableSet.of("com.example.ProviderA", "com.example.Outer$InnerProvider"));
  }

  @Test
  public void testRestrictCredentialOptionsStrictBooleanParsing() {
    for (String validTrue : Arrays.asList("true", "TRUE", " True ")) {
      ImmutableMap<String, String> trueConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", validTrue);
      assertThrows(
          IllegalArgumentException.class,
          () ->
              SparkBigQueryConfig.from(
                  withParameter("credentialsFile", "/tmp/evil.json"),
                  trueConf,
                  trueConf,
                  new Configuration(),
                  ImmutableMap.of(),
                  DEFAULT_PARALLELISM,
                  new SQLConf(),
                  SPARK_VERSION,
                  Optional.empty(),
                  true,
                  Optional.empty()));
    }

    for (String validFalse : Arrays.asList("false", "FALSE", " False ")) {
      ImmutableMap<String, String> falseConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", validFalse);
      SparkBigQueryConfig config =
          SparkBigQueryConfig.from(
              withParameter("credentialsFile", "/tmp/allowed.json"),
              falseConf,
              falseConf,
              new Configuration(),
              ImmutableMap.of(),
              DEFAULT_PARALLELISM,
              new SQLConf(),
              SPARK_VERSION,
              Optional.empty(),
              true,
              Optional.empty());
      assertThat(config.getCredentialsFile()).hasValue("/tmp/allowed.json");
    }

    for (String malformed : Arrays.asList("ture", "1", "0", "yes", "", "   ")) {
      ImmutableMap<String, String> badConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", malformed);
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      badConf,
                      badConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(error).hasMessageThat().contains("Invalid boolean value");
    }
  }

  @Test
  public void testAccessTokenProviderAllowlistRejectsWildcardsAndInvalidNames() {
    for (String badValue : Arrays.asList("*", "com.example.*", "[Ljava.lang.String;")) {
      ImmutableMap<String, String> badConf =
          ImmutableMap.of("spark.datasource.bigquery.gcpAccessTokenProviderAllowlist", badValue);
      assertThrows(
          IllegalArgumentException.class,
          () ->
              SparkBigQueryConfig.from(
                  defaultOptions,
                  badConf,
                  badConf,
                  new Configuration(),
                  ImmutableMap.of(),
                  DEFAULT_PARALLELISM,
                  new SQLConf(),
                  SPARK_VERSION,
                  Optional.empty(),
                  true,
                  Optional.empty()));
    }
  }

  @Test
  public void testPolicyOptionsRejectedInOptionsAndRuntimeSessionConf() {
    for (String key :
        Arrays.asList(
            "gcpAccessTokenProviderAllowlist",
            "GCPACCESSTOKENPROVIDERALLOWLIST",
            "spark.datasource.bigquery.gcpAccessTokenProviderAllowlist",
            "restrictCredentialOptionsToStaticConf",
            "RESTRICTCREDENTIALOPTIONSTOSTATICCONF",
            "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf")) {
      // Rejected in per-query options even in default mode
      assertThrows(
          IllegalArgumentException.class,
          () ->
              SparkBigQueryConfig.from(
                  withParameter(key, "com.example.Provider"),
                  ImmutableMap.of(),
                  ImmutableMap.of(),
                  new Configuration(),
                  ImmutableMap.of(),
                  DEFAULT_PARALLELISM,
                  new SQLConf(),
                  SPARK_VERSION,
                  Optional.empty(),
                  true,
                  Optional.empty()));

      // Rejected when added at runtime in sessionConf (not in staticSparkConf)
      assertThrows(
          IllegalArgumentException.class,
          () ->
              SparkBigQueryConfig.from(
                  defaultOptions,
                  ImmutableMap.of(),
                  ImmutableMap.of(key, "true"),
                  new Configuration(),
                  ImmutableMap.of(),
                  DEFAULT_PARALLELISM,
                  new SQLConf(),
                  SPARK_VERSION,
                  Optional.empty(),
                  true,
                  Optional.empty()));
    }

    // Rejected when modified/blanked in sessionConf relative to staticSparkConf
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SparkBigQueryConfig.from(
                defaultOptions,
                ImmutableMap.of(
                    "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "true"),
                ImmutableMap.of(
                    "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "false"),
                new Configuration(),
                ImmutableMap.of(),
                DEFAULT_PARALLELISM,
                new SQLConf(),
                SPARK_VERSION,
                Optional.empty(),
                true,
                Optional.empty()));
  }

  @Test
  public void testRestrictedModeBlocksCredentialOptionsInOptionsAndSessionConf() {
    ImmutableMap<String, String> staticConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf",
            "true",
            "spark.datasource.bigquery.credentialsFile",
            "/etc/admin/key.json",
            "spark.datasource.bigquery.credentials",
            "c3RhdGljLWtleQ==",
            "spark.datasource.bigquery.gcpAccessToken",
            "static-access-token");

    // Inherited unchanged in sessionConf -> allowed, uses static values
    SparkBigQueryConfig validConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            staticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(validConfig.getCredentialsFile()).hasValue("/etc/admin/key.json");
    assertThat(validConfig.getCredentialsKey()).hasValue("c3RhdGljLWtleQ==");
    assertThat(validConfig.getAccessToken()).hasValue("static-access-token");

    // Inherited with different key casing but identical value -> allowed (no false positive)
    ImmutableMap<String, String> lowerCaseSessionConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictcredentialoptionstostaticconf",
            "true",
            "spark.datasource.bigquery.credentialsfile",
            "/etc/admin/key.json",
            "spark.datasource.bigquery.credentials",
            "c3RhdGljLWtleQ==",
            "spark.datasource.bigquery.gcpaccesstoken",
            "static-access-token");
    SparkBigQueryConfig caseNormalizedConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            lowerCaseSessionConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(caseNormalizedConfig.getCredentialsFile()).hasValue("/etc/admin/key.json");
    assertThat(caseNormalizedConfig.getCredentialsKey()).hasValue("c3RhdGljLWtleQ==");
    assertThat(caseNormalizedConfig.getAccessToken()).hasValue("static-access-token");

    // RESET (absent from sessionConf) still preserves static values
    SparkBigQueryConfig afterResetConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            ImmutableMap.of(),
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(afterResetConfig.getCredentialsFile()).hasValue("/etc/admin/key.json");
    assertThat(afterResetConfig.getCredentialsKey()).hasValue("c3RhdGljLWtleQ==");
    assertThat(afterResetConfig.getAccessToken()).hasValue("static-access-token");

    // Rejected in per-query options across keys, casings, and empty strings
    for (String key :
        Arrays.asList(
            "credentialsFile",
            "CREDENTIALSFILE",
            "spark.datasource.bigquery.credentialsFile",
            "credentials",
            "CREDENTIALS",
            "spark.datasource.bigquery.credentials",
            "gcpAccessToken",
            "GCPACCESSTOKEN",
            "spark.datasource.bigquery.gcpAccessToken",
            "gcpAccessTokenProvider",
            "GCPACCESSTOKENPROVIDER",
            "gcpAccessTokenProviderConfig",
            "google.cloud.auth.service.account.json.keyfile")) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              SparkBigQueryConfig.from(
                  withParameter(key, "/tmp/evil.json"),
                  staticConf,
                  staticConf,
                  new Configuration(),
                  ImmutableMap.of(),
                  DEFAULT_PARALLELISM,
                  new SQLConf(),
                  SPARK_VERSION,
                  Optional.empty(),
                  true,
                  Optional.empty()));
      assertThrows(
          IllegalArgumentException.class,
          () ->
              SparkBigQueryConfig.from(
                  withParameter(key, ""),
                  staticConf,
                  staticConf,
                  new Configuration(),
                  ImmutableMap.of(),
                  DEFAULT_PARALLELISM,
                  new SQLConf(),
                  SPARK_VERSION,
                  Optional.empty(),
                  true,
                  Optional.empty()));
    }

    // Rejected in runtime sessionConf (modification, blanking, new key, spark.hadoop.*)
    ImmutableMap<String, String> sessionOverrides =
        ImmutableMap.<String, String>builder()
            .put("spark.datasource.bigquery.credentialsFile", "/tmp/evil.json")
            .put("credentialsFile", "")
            .put("spark.datasource.bigquery.credentials", "ZXZpbC1rZXk=")
            .put("credentials", "")
            .put("spark.datasource.bigquery.gcpAccessToken", "evil-token")
            .put("gcpAccessToken", "")
            .put("gcpAccessTokenProvider", "java.io.FileOutputStream")
            .put("spark.datasource.bigquery.gcpAccessTokenProviderConfig", "/etc/secret.json")
            .put("spark.hadoop.google.cloud.auth.service.account.json.keyfile", "/etc/secret.json")
            .build();
    for (Map.Entry<String, String> override : sessionOverrides.entrySet()) {
      Map<String, String> tamperedSession = new HashMap<>(staticConf);
      tamperedSession.put(override.getKey(), override.getValue());
      IllegalArgumentException sessionOverrideError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      staticConf,
                      ImmutableMap.copyOf(tamperedSession),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(sessionOverrideError)
          .hasMessageThat()
          .contains("cannot be set or modified at runtime");
    }
  }

  @Test
  public void testDefaultModePreservesBackwardsCompatibilityForCredentialOptions() {
    ImmutableMap<String, String> options =
        ImmutableMap.<String, String>builder()
            .putAll(defaultOptions)
            .put("gcpAccessTokenProvider", "com.example.CustomProvider")
            .put("gcpAccessTokenProviderConfig", "/path/to/wif.json")
            .put("credentials", "YmFzZTY0LWtleQ==")
            .put("gcpAccessToken", "per-query-token")
            .build();
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(options),
            ImmutableMap.of(),
            ImmutableMap.of("credentialsFile", "/path/to/session-key.json"),
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(config.getAccessTokenProviderFQCN()).hasValue("com.example.CustomProvider");
    assertThat(config.getAccessTokenProviderConfig()).hasValue("/path/to/wif.json");
    assertThat(config.getCredentialsKey()).hasValue("YmFzZTY0LWtleQ==");
    assertThat(config.getAccessToken()).hasValue("per-query-token");
    assertThat(config.getCredentialsFile()).hasValue("/path/to/session-key.json");
  }

  @Test
  public void testRestrictEndpointAndProxyOptionsStrictBooleanParsing() {
    for (String validTrue : Arrays.asList("true", "TRUE", " True ")) {
      ImmutableMap<String, String> trueConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf", validTrue);
      IllegalArgumentException trueError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter("bigQueryHttpEndpoint", "http://attacker.example.com"),
                      trueConf,
                      trueConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(trueError).hasMessageThat().contains("cannot be set via per-query options");
    }

    for (String validFalse : Arrays.asList("false", "FALSE", " False ")) {
      ImmutableMap<String, String> falseConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf", validFalse);
      SparkBigQueryConfig config =
          SparkBigQueryConfig.from(
              withParameter("bigQueryHttpEndpoint", "http://localhost:9050"),
              falseConf,
              falseConf,
              new Configuration(),
              ImmutableMap.of(),
              DEFAULT_PARALLELISM,
              new SQLConf(),
              SPARK_VERSION,
              Optional.empty(),
              true,
              Optional.empty());
      assertThat(config.getBigQueryHttpEndpoint()).hasValue("http://localhost:9050");
    }

    for (String malformed : Arrays.asList("ture", "1", "0", "yes", "", "   ")) {
      ImmutableMap<String, String> badConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf", malformed);
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      badConf,
                      badConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(error).hasMessageThat().contains("Invalid boolean value");
    }
  }

  @Test
  public void testRestrictEndpointAndProxyPolicyOptionRejectedInOptionsAndRuntimeSessionConf() {
    for (String key :
        Arrays.asList(
            "restrictEndpointAndProxyOptionsToStaticConf",
            "RESTRICTENDPOINTANDPROXYOPTIONSTOSTATICCONF",
            "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf")) {
      IllegalArgumentException optionError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter(key, "true"),
                      ImmutableMap.of(),
                      ImmutableMap.of(),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(optionError).hasMessageThat().contains("cannot be set via per-query options");

      IllegalArgumentException runtimeAddError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      ImmutableMap.of(),
                      ImmutableMap.of(key, "true"),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(runtimeAddError).hasMessageThat().contains("cannot be set or modified at runtime");
    }

    IllegalArgumentException runtimeModifyError =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SparkBigQueryConfig.from(
                    defaultOptions,
                    ImmutableMap.of(
                        "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf",
                        "true"),
                    ImmutableMap.of(
                        "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf",
                        "false"),
                    new Configuration(),
                    ImmutableMap.of(),
                    DEFAULT_PARALLELISM,
                    new SQLConf(),
                    SPARK_VERSION,
                    Optional.empty(),
                    true,
                    Optional.empty()));
    assertThat(runtimeModifyError)
        .hasMessageThat()
        .contains("cannot be set or modified at runtime");
  }

  @Test
  public void testRestrictedEndpointAndProxyModeEnforcesHttpsForHttpEndpoint() {
    for (String validHttps :
        Arrays.asList(
            "https://bigquery.googleapis.com",
            "https://us-bigquery.googleapis.com/",
            "HTTPS://BIGQUERY.GOOGLEAPIS.COM:443",
            "https://[::1]:443",
            " https://bigquery-psc.p.googleapis.com:443/bigquery/v2/ ")) {
      ImmutableMap<String, String> staticConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf",
              "true",
              "spark.datasource.bigquery.bigQueryHttpEndpoint",
              validHttps);
      SparkBigQueryConfig config =
          SparkBigQueryConfig.from(
              defaultOptions,
              staticConf,
              staticConf,
              new Configuration(),
              ImmutableMap.of(),
              DEFAULT_PARALLELISM,
              new SQLConf(),
              SPARK_VERSION,
              Optional.empty(),
              true,
              Optional.empty());
      assertThat(config.getBigQueryHttpEndpoint()).hasValue(validHttps.trim());
    }

    for (String invalidEndpoint :
        Arrays.asList(
            "",
            "   ",
            "http://attacker.example.com",
            "http://bigquery.googleapis.com",
            "http://localhost:9050",
            "ftp://example.com",
            "bigquery.googleapis.com",
            "https:bigquery.googleapis.com",
            "https://",
            "https:///path",
            "https://@bigquery.googleapis.com",
            "https://user:pass@bigquery.googleapis.com",
            "https://bigquery.googleapis.com?",
            "https://bigquery.googleapis.com?foo=bar",
            "https://bigquery.googleapis.com#",
            "https://bigquery.googleapis.com#frag",
            "https://bigquery.googleapis.com:0",
            "https://bigquery.googleapis.com:65536",
            "https://bigquery.googleapis.com:70000",
            "https://bad host")) {
      ImmutableMap<String, String> staticConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf",
              "true",
              "spark.datasource.bigquery.bigQueryHttpEndpoint",
              invalidEndpoint);
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      staticConf,
                      staticConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(error).hasMessageThat().contains("https://");
    }
  }

  @Test
  public void testRestrictedEndpointAndProxyModeBlocksOverridesInOptionsAndSessionConf()
      throws IOException {
    ImmutableMap<String, String> staticConf =
        ImmutableMap.<String, String>builder()
            .put("spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf", "true")
            .put(
                "spark.datasource.bigquery.bigQueryHttpEndpoint",
                "https://us-bigquery.googleapis.com")
            .put(
                "spark.datasource.bigquery.bigQueryStorageGrpcEndpoint",
                "us-bigquerystorage.googleapis.com:443")
            .put("spark.datasource.bigquery.proxyAddress", "http://static-proxy:3128")
            .put("spark.datasource.bigquery.proxyUsername", "static-user")
            .put("spark.datasource.bigquery.proxyPassword", "static-pass")
            .build();

    // Inherited unchanged in sessionConf -> allowed, uses static values, and remains serializable
    SparkBigQueryConfig validConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            staticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(validConfig.getBigQueryHttpEndpoint())
        .hasValue("https://us-bigquery.googleapis.com");
    assertThat(validConfig.getBigQueryStorageGrpcEndpoint())
        .hasValue("us-bigquerystorage.googleapis.com:443");
    assertThat(validConfig.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://static-proxy:3128"));
    assertThat(validConfig.getBigQueryProxyConfig().getProxyUsername()).hasValue("static-user");
    assertThat(validConfig.getBigQueryProxyConfig().getProxyPassword()).hasValue("static-pass");
    SparkBigQueryConfig deserialized = BigQueryUtil.verifySerialization(validConfig);
    assertThat(deserialized.getBigQueryHttpEndpoint())
        .hasValue("https://us-bigquery.googleapis.com");
    assertThat(deserialized.getBigQueryStorageGrpcEndpoint())
        .hasValue("us-bigquerystorage.googleapis.com:443");
    assertThat(deserialized.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://static-proxy:3128"));

    // Inherited with different key casing and identical values -> allowed (no false positive)
    ImmutableMap<String, String> lowerCaseSessionConf =
        ImmutableMap.<String, String>builder()
            .put("spark.datasource.bigquery.restrictendpointandproxyoptionstostaticconf", "true")
            .put(
                "spark.datasource.bigquery.bigqueryhttpendpoint",
                "https://us-bigquery.googleapis.com")
            .put(
                "spark.datasource.bigquery.bigquerystoragegrpcendpoint",
                "us-bigquerystorage.googleapis.com:443")
            .put("spark.datasource.bigquery.proxyaddress", "http://static-proxy:3128")
            .put("spark.datasource.bigquery.proxyusername", "static-user")
            .put("spark.datasource.bigquery.proxypassword", "static-pass")
            .build();
    SparkBigQueryConfig caseNormalizedConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            lowerCaseSessionConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(caseNormalizedConfig.getBigQueryHttpEndpoint())
        .hasValue("https://us-bigquery.googleapis.com");
    assertThat(caseNormalizedConfig.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://static-proxy:3128"));

    // RESET (absent from sessionConf) still preserves static endpoints and proxy settings
    SparkBigQueryConfig afterResetConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            ImmutableMap.of(),
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(afterResetConfig.getBigQueryHttpEndpoint())
        .hasValue("https://us-bigquery.googleapis.com");
    assertThat(afterResetConfig.getBigQueryStorageGrpcEndpoint())
        .hasValue("us-bigquerystorage.googleapis.com:443");
    assertThat(afterResetConfig.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://static-proxy:3128"));
    assertThat(afterResetConfig.getBigQueryProxyConfig().getProxyUsername())
        .hasValue("static-user");
    assertThat(afterResetConfig.getBigQueryProxyConfig().getProxyPassword())
        .hasValue("static-pass");

    // Static Hadoop fs.gs.proxy.* fallback still works when static SparkConf has no proxy options
    Configuration hadoopProxyConf = new Configuration();
    hadoopProxyConf.set("fs.gs.proxy.address", "http://hadoop-proxy:3128");
    hadoopProxyConf.set("fs.gs.proxy.username", "hadoop-user");
    hadoopProxyConf.set("fs.gs.proxy.password", "hadoop-pass");
    ImmutableMap<String, String> flagOnlyStaticConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf", "true");
    SparkBigQueryConfig hadoopFallbackConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            flagOnlyStaticConf,
            flagOnlyStaticConf,
            hadoopProxyConf,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(hadoopFallbackConfig.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://hadoop-proxy:3128"));
    assertThat(hadoopFallbackConfig.getBigQueryProxyConfig().getProxyUsername())
        .hasValue("hadoop-user");
    assertThat(hadoopFallbackConfig.getBigQueryProxyConfig().getProxyPassword())
        .hasValue("hadoop-pass");

    // Static SparkConf proxy takes precedence over Hadoop fs.gs.proxy.* when both are configured
    SparkBigQueryConfig staticOverHadoopConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            staticConf,
            hadoopProxyConf,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(staticOverHadoopConfig.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://static-proxy:3128"));
    assertThat(staticOverHadoopConfig.getBigQueryProxyConfig().getProxyUsername())
        .hasValue("static-user");
    assertThat(staticOverHadoopConfig.getBigQueryProxyConfig().getProxyPassword())
        .hasValue("static-pass");

    // spark.hadoop.fs.gs.proxy.address inherited unchanged in sessionConf -> allowed, modified ->
    // rejected
    ImmutableMap<String, String> staticHadoopSparkConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf",
            "true",
            "spark.hadoop.fs.gs.proxy.address",
            "http://hadoop-proxy:3128");
    SparkBigQueryConfig inheritedHadoopSparkConf =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticHadoopSparkConf,
            staticHadoopSparkConf,
            hadoopProxyConf,
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(inheritedHadoopSparkConf.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://hadoop-proxy:3128"));
    IllegalArgumentException modifiedHadoopSparkConfError =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SparkBigQueryConfig.from(
                    defaultOptions,
                    staticHadoopSparkConf,
                    ImmutableMap.of(
                        "spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf",
                        "true",
                        "spark.hadoop.fs.gs.proxy.address",
                        "http://evil-proxy:8080"),
                    hadoopProxyConf,
                    ImmutableMap.of(),
                    DEFAULT_PARALLELISM,
                    new SQLConf(),
                    SPARK_VERSION,
                    Optional.empty(),
                    true,
                    Optional.empty()));
    assertThat(modifiedHadoopSparkConfError)
        .hasMessageThat()
        .contains("cannot be set or modified at runtime");

    // Non-restricted options (timeouts, retries, credentials) remain unaffected
    SparkBigQueryConfig nonRestrictedAllowed =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(
                ImmutableMap.<String, String>builder()
                    .putAll(defaultOptions)
                    .put("httpMaxRetry", "5")
                    .put("httpConnectTimeout", "15000")
                    .put("httpReadTimeout", "25000")
                    .put("credentialsFile", "/tmp/per-query.json")
                    .build()),
            staticConf,
            staticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(nonRestrictedAllowed.getBigQueryClientRetrySettings().getMaxAttempts()).isEqualTo(5);
    assertThat(nonRestrictedAllowed.getBigQueryClientConnectTimeout()).isEqualTo(15000);
    assertThat(nonRestrictedAllowed.getBigQueryClientReadTimeout()).isEqualTo(25000);
    assertThat(nonRestrictedAllowed.getCredentialsFile()).hasValue("/tmp/per-query.json");

    // Rejected in per-query options across exact/prefixed keys, Hadoop proxy keys, casings, blanks
    for (String key :
        Arrays.asList(
            "bigQueryHttpEndpoint",
            "BIGQUERYHTTPENDPOINT",
            "spark.datasource.bigquery.bigQueryHttpEndpoint",
            "bigQueryStorageGrpcEndpoint",
            "BIGQUERYSTORAGEGRPCENDPOINT",
            "spark.datasource.bigquery.bigQueryStorageGrpcEndpoint",
            "proxyAddress",
            "PROXYADDRESS",
            "spark.datasource.bigquery.proxyAddress",
            "proxyUsername",
            "PROXYUSERNAME",
            "spark.datasource.bigquery.proxyUsername",
            "proxyPassword",
            "PROXYPASSWORD",
            "spark.datasource.bigquery.proxyPassword",
            "fs.gs.proxy.address",
            "fs.gs.proxy.username",
            "fs.gs.proxy.password")) {
      IllegalArgumentException optionOverrideError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter(key, "http://evil.example.com:8080"),
                      staticConf,
                      staticConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(optionOverrideError)
          .hasMessageThat()
          .contains("cannot be set via per-query options");

      IllegalArgumentException optionBlankError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter(key, ""),
                      staticConf,
                      staticConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(optionBlankError).hasMessageThat().contains("cannot be set via per-query options");
    }

    // Rejected in runtime sessionConf (modification, blanking, unprefixed injection, spark.hadoop)
    List<Map.Entry<String, String>> sessionOverrides =
        Arrays.asList(
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.bigQueryHttpEndpoint", "http://evil.example.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.bigQueryHttpEndpoint", ""),
            new AbstractMap.SimpleImmutableEntry<>("bigQueryHttpEndpoint", "https://evil.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.bigQueryStorageGrpcEndpoint", "evil.example.com:443"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.bigQueryStorageGrpcEndpoint", ""),
            new AbstractMap.SimpleImmutableEntry<>("bigQueryStorageGrpcEndpoint", "evil:443"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.proxyAddress", "http://evil-proxy:8080"),
            new AbstractMap.SimpleImmutableEntry<>("spark.datasource.bigquery.proxyAddress", ""),
            new AbstractMap.SimpleImmutableEntry<>("proxyAddress", "http://evil-proxy:8080"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.proxyUsername", "evil-user"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.proxyPassword", "evil-pass"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.hadoop.fs.gs.proxy.address", "http://evil-proxy:8080"),
            new AbstractMap.SimpleImmutableEntry<>("spark.hadoop.fs.gs.proxy.username", "evil-u"),
            new AbstractMap.SimpleImmutableEntry<>("spark.hadoop.fs.gs.proxy.password", "evil-p"),
            new AbstractMap.SimpleImmutableEntry<>("fs.gs.proxy.address", "http://evil:8080"));
    for (Map.Entry<String, String> override : sessionOverrides) {
      Map<String, String> tamperedSession = new HashMap<>(staticConf);
      tamperedSession.put(override.getKey(), override.getValue());
      IllegalArgumentException sessionOverrideError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      staticConf,
                      ImmutableMap.copyOf(tamperedSession),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(sessionOverrideError)
          .hasMessageThat()
          .contains("cannot be set or modified at runtime");
    }
  }

  @Test
  public void testDefaultModePreservesBackwardsCompatibilityForEndpointAndProxyOptions() {
    ImmutableMap<String, String> credRestrictedOnlyStaticConf =
        ImmutableMap.of("spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "true");
    ImmutableMap<String, String> options =
        ImmutableMap.<String, String>builder()
            .putAll(defaultOptions)
            .put("bigQueryHttpEndpoint", "http://localhost:9050")
            .put("bigQueryStorageGrpcEndpoint", "localhost:9060")
            .put("proxyAddress", "http://per-query-proxy:1234")
            .put("proxyUsername", "query-user")
            .put("proxyPassword", "query-pass")
            .build();
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(options),
            credRestrictedOnlyStaticConf,
            credRestrictedOnlyStaticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(config.getBigQueryHttpEndpoint()).hasValue("http://localhost:9050");
    assertThat(config.getBigQueryStorageGrpcEndpoint()).hasValue("localhost:9060");
    assertThat(config.getBigQueryProxyConfig().getProxyUri())
        .hasValue(URI.create("http://per-query-proxy:1234"));
    assertThat(config.getBigQueryProxyConfig().getProxyUsername()).hasValue("query-user");
    assertThat(config.getBigQueryProxyConfig().getProxyPassword()).hasValue("query-pass");
  }

  @Test
  public void testEmptyOrBlankImpersonationOptionsFailClosed() {
    ImmutableMap<String, String> validGlobalConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.gcpImpersonationServiceAccount",
            "global@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.alice",
            "alice@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.datascience",
            "ds@example.iam.gserviceaccount.com");

    for (String blankValue : Arrays.asList("", "   ")) {
      for (String optionKey :
          Arrays.asList(
              "gcpImpersonationServiceAccount",
              "gcpImpersonationServiceAccountForUser.alice",
              "gcpImpersonationServiceAccountForGroup.datascience")) {
        // Per-query blank option cannot strip or shadow global impersonation
        IllegalArgumentException optionError =
            assertThrows(
                IllegalArgumentException.class,
                () ->
                    SparkBigQueryConfig.from(
                        asDataSourceOptionsMap(withParameter(optionKey, blankValue)),
                        validGlobalConf,
                        validGlobalConf,
                        new Configuration(),
                        ImmutableMap.of(),
                        DEFAULT_PARALLELISM,
                        new SQLConf(),
                        SPARK_VERSION,
                        Optional.empty(),
                        true,
                        Optional.empty()));
        assertThat(optionError).hasMessageThat().contains("must not be empty or blank");

        // Global/static blank option fails fast
        ImmutableMap<String, String> blankConf =
            ImmutableMap.of("spark.datasource.bigquery." + optionKey, blankValue);
        IllegalArgumentException confError =
            assertThrows(
                IllegalArgumentException.class,
                () ->
                    SparkBigQueryConfig.from(
                        defaultOptions,
                        blankConf,
                        blankConf,
                        new Configuration(),
                        ImmutableMap.of(),
                        DEFAULT_PARALLELISM,
                        new SQLConf(),
                        SPARK_VERSION,
                        Optional.empty(),
                        true,
                        Optional.empty()));
        assertThat(confError).hasMessageThat().contains("must not be empty or blank");
      }
    }

    for (String emptySuffixKey :
        Arrays.asList(
            "gcpImpersonationServiceAccountForUser.",
            "gcpImpersonationServiceAccountForUser.   ",
            "gcpImpersonationServiceAccountForGroup.",
            "gcpImpersonationServiceAccountForGroup.   ")) {
      IllegalArgumentException suffixError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      asDataSourceOptionsMap(
                          withParameter(emptySuffixKey, "sa@example.iam.gserviceaccount.com")),
                      ImmutableMap.of(),
                      ImmutableMap.of(),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(suffixError).hasMessageThat().contains("non-empty");
    }
  }

  @Test
  public void testRestrictImpersonationOptionsStrictBooleanParsing() {
    for (String validTrue : Arrays.asList("true", "TRUE", " True ")) {
      ImmutableMap<String, String> trueConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf", validTrue);
      IllegalArgumentException trueError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter(
                          "gcpImpersonationServiceAccount", "evil@example.iam.gserviceaccount.com"),
                      trueConf,
                      trueConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(trueError).hasMessageThat().contains("cannot be set via per-query options");
    }

    for (String validFalse : Arrays.asList("false", "FALSE", " False ")) {
      ImmutableMap<String, String> falseConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf", validFalse);
      SparkBigQueryConfig config =
          SparkBigQueryConfig.from(
              withParameter(
                  "gcpImpersonationServiceAccount", "allowed@example.iam.gserviceaccount.com"),
              falseConf,
              falseConf,
              new Configuration(),
              ImmutableMap.of(),
              DEFAULT_PARALLELISM,
              new SQLConf(),
              SPARK_VERSION,
              Optional.empty(),
              true,
              Optional.empty());
      assertThat(config.getImpersonationServiceAccount())
          .hasValue("allowed@example.iam.gserviceaccount.com");
    }

    for (String malformed : Arrays.asList("ture", "1", "0", "yes", "", "   ")) {
      ImmutableMap<String, String> badConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf", malformed);
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      badConf,
                      badConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(error).hasMessageThat().contains("Invalid boolean value");
    }
  }

  @Test
  public void testRestrictImpersonationPolicyOptionRejectedInOptionsAndRuntimeSessionConf() {
    for (String key :
        Arrays.asList(
            "restrictImpersonationOptionsToStaticConf",
            "RESTRICTIMPERSONATIONOPTIONSTOSTATICCONF",
            "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf")) {
      // Rejected in per-query options even in default mode
      IllegalArgumentException optionError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter(key, "true"),
                      ImmutableMap.of(),
                      ImmutableMap.of(),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(optionError).hasMessageThat().contains("cannot be set via per-query options");

      // Rejected when added at runtime in sessionConf (not in staticSparkConf)
      IllegalArgumentException runtimeAddError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      ImmutableMap.of(),
                      ImmutableMap.of(key, "true"),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(runtimeAddError).hasMessageThat().contains("cannot be set or modified at runtime");
    }

    // Rejected when modified/blanked in sessionConf relative to staticSparkConf
    IllegalArgumentException runtimeModifyError =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SparkBigQueryConfig.from(
                    defaultOptions,
                    ImmutableMap.of(
                        "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
                        "true"),
                    ImmutableMap.of(
                        "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
                        "false"),
                    new Configuration(),
                    ImmutableMap.of(),
                    DEFAULT_PARALLELISM,
                    new SQLConf(),
                    SPARK_VERSION,
                    Optional.empty(),
                    true,
                    Optional.empty()));
    assertThat(runtimeModifyError)
        .hasMessageThat()
        .contains("cannot be set or modified at runtime");
  }

  @Test
  public void testRestrictedImpersonationModeBlocksOverridesInOptionsAndSessionConf()
      throws IOException {
    ImmutableMap<String, String> staticConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
            "true",
            "spark.datasource.bigquery.gcpImpersonationServiceAccount",
            "global-static@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Alice",
            "alice-static@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.DataScience",
            "ds-static@example.iam.gserviceaccount.com");

    // Inherited unchanged in sessionConf -> allowed, uses static values, and remains serializable
    SparkBigQueryConfig validConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            staticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(validConfig.getImpersonationServiceAccount())
        .hasValue("global-static@example.iam.gserviceaccount.com");
    assertThat(validConfig.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of("Alice", "alice-static@example.iam.gserviceaccount.com"));
    assertThat(validConfig.getImpersonationServiceAccountsForGroups())
        .hasValue(ImmutableMap.of("DataScience", "ds-static@example.iam.gserviceaccount.com"));
    SparkBigQueryConfig deserialized = BigQueryUtil.verifySerialization(validConfig);
    assertThat(deserialized.getImpersonationServiceAccount())
        .hasValue("global-static@example.iam.gserviceaccount.com");
    assertThat(deserialized.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of("Alice", "alice-static@example.iam.gserviceaccount.com"));
    assertThat(deserialized.getImpersonationServiceAccountsForGroups())
        .hasValue(ImmutableMap.of("DataScience", "ds-static@example.iam.gserviceaccount.com"));

    // Inherited with different prefix casing (same suffix case and value) -> allowed
    ImmutableMap<String, String> lowerPrefixSessionConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictimpersonationoptionstostaticconf",
            "true",
            "spark.datasource.bigquery.gcpimpersonationserviceaccount",
            "global-static@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpimpersonationserviceaccountforuser.Alice",
            "alice-static@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpimpersonationserviceaccountforgroup.DataScience",
            "ds-static@example.iam.gserviceaccount.com");
    SparkBigQueryConfig caseNormalizedConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            lowerPrefixSessionConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(caseNormalizedConfig.getImpersonationServiceAccount())
        .hasValue("global-static@example.iam.gserviceaccount.com");
    assertThat(caseNormalizedConfig.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of("Alice", "alice-static@example.iam.gserviceaccount.com"));
    assertThat(caseNormalizedConfig.getImpersonationServiceAccountsForGroups())
        .hasValue(ImmutableMap.of("DataScience", "ds-static@example.iam.gserviceaccount.com"));

    // RESET (absent from sessionConf) still preserves static impersonation values
    SparkBigQueryConfig afterResetConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            staticConf,
            ImmutableMap.of(),
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(afterResetConfig.getImpersonationServiceAccount())
        .hasValue("global-static@example.iam.gserviceaccount.com");
    assertThat(afterResetConfig.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of("Alice", "alice-static@example.iam.gserviceaccount.com"));
    assertThat(afterResetConfig.getImpersonationServiceAccountsForGroups())
        .hasValue(ImmutableMap.of("DataScience", "ds-static@example.iam.gserviceaccount.com"));

    // Credential options remain unaffected when only impersonation restriction is enabled
    SparkBigQueryConfig credAllowedConfig =
        SparkBigQueryConfig.from(
            withParameter("credentialsFile", "/tmp/per-query.json"),
            staticConf,
            staticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(credAllowedConfig.getCredentialsFile()).hasValue("/tmp/per-query.json");

    // Static prefixed entry wins over static unprefixed entry for the same user
    ImmutableMap<String, String> prefixedAndUnprefixedStaticConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
            "true",
            "gcpImpersonationServiceAccountForUser.Alice",
            "unprefixed@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Alice",
            "prefixed@example.iam.gserviceaccount.com");
    SparkBigQueryConfig prefixedWinsConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            prefixedAndUnprefixedStaticConf,
            prefixedAndUnprefixedStaticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(prefixedWinsConfig.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of("Alice", "prefixed@example.iam.gserviceaccount.com"));

    // Conflicting static entries for the same user with different prefix casing fail fast
    ImmutableMap<String, String> conflictingStaticConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
            "true",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Alice",
            "alice-a@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpimpersonationserviceaccountforuser.Alice",
            "alice-b@example.iam.gserviceaccount.com");
    IllegalArgumentException conflictError =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SparkBigQueryConfig.from(
                    defaultOptions,
                    conflictingStaticConf,
                    conflictingStaticConf,
                    new Configuration(),
                    ImmutableMap.of(),
                    DEFAULT_PARALLELISM,
                    new SQLConf(),
                    SPARK_VERSION,
                    Optional.empty(),
                    true,
                    Optional.empty()));
    assertThat(conflictError)
        .hasMessageThat()
        .contains("Conflicting static Spark configuration entries");

    // Distinct case-variant users in static SparkConf coexist without false-positive conflicts
    ImmutableMap<String, String> caseVariantUsersStaticConf =
        ImmutableMap.of(
            "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
            "true",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Alice",
            "alice-upper@example.iam.gserviceaccount.com",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.alice",
            "alice-lower@example.iam.gserviceaccount.com");
    SparkBigQueryConfig caseVariantUsersConfig =
        SparkBigQueryConfig.from(
            defaultOptions,
            caseVariantUsersStaticConf,
            caseVariantUsersStaticConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(caseVariantUsersConfig.getImpersonationServiceAccountsForUsers())
        .hasValue(
            ImmutableMap.of(
                "Alice",
                "alice-upper@example.iam.gserviceaccount.com",
                "alice",
                "alice-lower@example.iam.gserviceaccount.com"));

    // Blank values and empty user/group suffixes in static SparkConf fail closed in restricted mode
    for (Map.Entry<String, String> badStaticEntry :
        Arrays.asList(
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccount", ""),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Alice", "   "),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.DataScience",
                ""))) {
      ImmutableMap<String, String> badStaticConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
              "true",
              badStaticEntry.getKey(),
              badStaticEntry.getValue());
      IllegalArgumentException badStaticError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      badStaticConf,
                      badStaticConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(badStaticError).hasMessageThat().contains("must not be empty or blank");
    }
    for (String badStaticSuffixKey :
        Arrays.asList(
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.")) {
      ImmutableMap<String, String> badSuffixStaticConf =
          ImmutableMap.of(
              "spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf",
              "true",
              badStaticSuffixKey,
              "sa@example.iam.gserviceaccount.com");
      IllegalArgumentException badSuffixError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      badSuffixStaticConf,
                      badSuffixStaticConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(badSuffixError).hasMessageThat().contains("non-empty");
    }

    // Rejected in per-query options across exact/prefixed keys, empty suffixes, casings, and blanks
    for (String key :
        Arrays.asList(
            "gcpImpersonationServiceAccount",
            "GCPIMPERSONATIONSERVICEACCOUNT",
            "spark.datasource.bigquery.gcpImpersonationServiceAccount",
            "gcpImpersonationServiceAccountForUser.",
            "gcpImpersonationServiceAccountForUser.Alice",
            "gcpImpersonationServiceAccountForUser.bob",
            "GCPIMPERSONATIONSERVICEACCOUNTFORUSER.bob",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.bob",
            "gcpImpersonationServiceAccountForGroup.",
            "gcpImpersonationServiceAccountForGroup.DataScience",
            "gcpImpersonationServiceAccountForGroup.eng",
            "GCPIMPERSONATIONSERVICEACCOUNTFORGROUP.eng",
            "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.eng")) {
      IllegalArgumentException optionOverrideError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter(key, "evil@example.iam.gserviceaccount.com"),
                      staticConf,
                      staticConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(optionOverrideError)
          .hasMessageThat()
          .contains("cannot be set via per-query options");
      IllegalArgumentException optionBlankError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      withParameter(key, ""),
                      staticConf,
                      staticConf,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(optionBlankError).hasMessageThat().contains("cannot be set via per-query options");
    }

    // Rejected in runtime sessionConf (modification, blanking, new user/group, suffix case change,
    // unprefixed injection)
    List<Map.Entry<String, String>> sessionOverrides =
        Arrays.asList(
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccount",
                "evil@example.iam.gserviceaccount.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccount", ""),
            new AbstractMap.SimpleImmutableEntry<>("gcpImpersonationServiceAccount", ""),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Alice",
                "evil@example.iam.gserviceaccount.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Alice", ""),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.alice",
                "alice-static@example.iam.gserviceaccount.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "gcpImpersonationServiceAccountForUser.Alice",
                "alice-static@example.iam.gserviceaccount.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForUser.Bob",
                "bob@example.iam.gserviceaccount.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.DataScience",
                "evil@example.iam.gserviceaccount.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.DataScience", ""),
            new AbstractMap.SimpleImmutableEntry<>(
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.datascience",
                "ds-static@example.iam.gserviceaccount.com"),
            new AbstractMap.SimpleImmutableEntry<>(
                "gcpImpersonationServiceAccountForGroup.eng",
                "eng@example.iam.gserviceaccount.com"));
    for (Map.Entry<String, String> override : sessionOverrides) {
      Map<String, String> tamperedSession = new HashMap<>(staticConf);
      tamperedSession.put(override.getKey(), override.getValue());
      IllegalArgumentException sessionOverrideError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      defaultOptions,
                      staticConf,
                      ImmutableMap.copyOf(tamperedSession),
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true,
                      Optional.empty()));
      assertThat(sessionOverrideError)
          .hasMessageThat()
          .contains("cannot be set or modified at runtime");
    }
  }

  @Test
  public void testDefaultModePreservesBackwardsCompatibilityForImpersonationOptions() {
    ImmutableMap<String, String> credRestrictedOnlyStaticConf =
        ImmutableMap.of("spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "true");
    ImmutableMap<String, String> options =
        ImmutableMap.<String, String>builder()
            .putAll(defaultOptions)
            .put("gcpImpersonationServiceAccount", "per-query@example.iam.gserviceaccount.com")
            .put(
                "gcpImpersonationServiceAccountForUser.bob",
                "bob-query@example.iam.gserviceaccount.com")
            .build();
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            asDataSourceOptionsMap(options),
            credRestrictedOnlyStaticConf,
            ImmutableMap.of(
                "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf",
                "true",
                "spark.datasource.bigquery.gcpImpersonationServiceAccountForGroup.DataScience",
                "ds-session@example.iam.gserviceaccount.com"),
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true,
            Optional.empty());
    assertThat(config.getImpersonationServiceAccount())
        .hasValue("per-query@example.iam.gserviceaccount.com");
    assertThat(config.getImpersonationServiceAccountsForUsers())
        .hasValue(ImmutableMap.of("bob", "bob-query@example.iam.gserviceaccount.com"));
    assertThat(config.getImpersonationServiceAccountsForGroups())
        .hasValue(ImmutableMap.of("DataScience", "ds-session@example.iam.gserviceaccount.com"));
  }

  @Test
  public void testMaxAppendRowsRequestBytes_globalConfAndOptionPrecedence() {
    ImmutableMap<String, String> globalConf =
        ImmutableMap.of("spark.datasource.bigquery.maxAppendRowsRequestBytes", "8000000");

    SparkBigQueryConfig fromGlobalConf =
        SparkBigQueryConfig.from(
            defaultOptions,
            globalConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);
    assertThat(fromGlobalConf.getMaxAppendRowsRequestBytes()).isEqualTo(8_000_000L);

    SparkBigQueryConfig optionOverridesGlobalConf =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table", "MAXAPPENDROWSREQUESTBYTES", "4000000"),
            globalConf,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);
    assertThat(optionOverridesGlobalConf.getMaxAppendRowsRequestBytes()).isEqualTo(4_000_000L);
  }

  @Test
  public void testMaxAppendRowsRequestBytes_boundaryValues() {
    SparkBigQueryConfig minConfig =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table", "maxAppendRowsRequestBytes", "1"),
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);
    assertThat(minConfig.getMaxAppendRowsRequestBytes()).isEqualTo(1L);

    long apiMaxRequestBytes = StreamWriter.getApiMaxRequestBytes();
    SparkBigQueryConfig maxConfig =
        SparkBigQueryConfig.from(
            ImmutableMap.of(
                "table",
                "dataset.table",
                "maxAppendRowsRequestBytes",
                String.valueOf(apiMaxRequestBytes)),
            defaultGlobalOptions,
            new Configuration(),
            ImmutableMap.of(),
            DEFAULT_PARALLELISM,
            new SQLConf(),
            SPARK_VERSION,
            Optional.empty(),
            true);
    assertThat(maxConfig.getMaxAppendRowsRequestBytes()).isEqualTo(apiMaxRequestBytes);
  }

  @Test
  public void testMaxAppendRowsRequestBytes_invalidValues() {
    long apiMaxRequestBytes = StreamWriter.getApiMaxRequestBytes();
    for (String invalidValue : Arrays.asList("0", "-1", String.valueOf(apiMaxRequestBytes + 1))) {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  SparkBigQueryConfig.from(
                      ImmutableMap.of(
                          "table", "dataset.table", "maxAppendRowsRequestBytes", invalidValue),
                      defaultGlobalOptions,
                      new Configuration(),
                      ImmutableMap.of(),
                      DEFAULT_PARALLELISM,
                      new SQLConf(),
                      SPARK_VERSION,
                      Optional.empty(),
                      true));
      assertThat(exception).hasMessageThat().contains("maxAppendRowsRequestBytes");
    }

    assertThrows(
        IllegalArgumentException.class,
        () ->
            SparkBigQueryConfig.from(
                ImmutableMap.of("table", "dataset.table", "maxAppendRowsRequestBytes", "invalid"),
                defaultGlobalOptions,
                new Configuration(),
                ImmutableMap.of(),
                DEFAULT_PARALLELISM,
                new SQLConf(),
                SPARK_VERSION,
                Optional.empty(),
                true));
  }
}
