/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.cloud.spark.bigquery.v2;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.bigquery.connector.common.BigQueryTracerFactory;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BigQueryReadSettings;
import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.bigquery.storage.v1.stub.EnhancedBigQueryReadStub;
import com.google.cloud.spark.bigquery.DataSourceVersion;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import com.google.cloud.spark.bigquery.v2.context.BigQueryDataSourceReaderContext;
import com.google.common.collect.ImmutableMap;
import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SQLContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.internal.SessionState;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import scala.collection.JavaConverters;

public class Spark31BigQueryTableTest {

  private static final TableId TABLE_ID = TableId.of("project", "dataset", "table");
  private static final TableInfo TABLE =
      TableInfo.of(
          TABLE_ID,
          StandardTableDefinition.of(Schema.of(Field.of("id", LegacySQLTypeName.INTEGER))));
  private static final StructType SPARK_SCHEMA =
      new StructType().add("id", DataTypes.LongType, /* nullable= */ true);

  @Test
  public void testMergeTableAndScanOptionsPreservesTableOptionsAndFiltersNulls() {
    Map<String, String> tableOptions =
        ImmutableMap.of(
            "table", "project.dataset.table",
            "parentProject", "project",
            "viewsEnabled", "false",
            "optimizedEmptyProjection", "false",
            "readDataFormat", "AVRO");

    assertThat(
            Spark31BigQueryTable.mergeTableAndScanOptions(
                tableOptions, CaseInsensitiveStringMap.empty()))
        .containsExactlyEntriesIn(tableOptions);

    Map<String, String> merged =
        Spark31BigQueryTable.mergeTableAndScanOptions(
            tableOptions,
            new CaseInsensitiveStringMap(
                ImmutableMap.of(
                    "READDATAFORMAT", "ARROW",
                    "filter", "id > 1",
                    "viewsEnabled", "false")));
    assertThat(merged)
        .containsExactly(
            "table", "project.dataset.table",
            "parentProject", "project",
            "viewsEnabled", "false",
            "optimizedEmptyProjection", "false",
            "READDATAFORMAT", "ARROW",
            "filter", "id > 1");

    // Null values in scanOptions must be stripped even when tableOptions is empty.
    Map<String, String> scanWithNull = new HashMap<>();
    scanWithNull.put("filter", "id > 1");
    scanWithNull.put("nullKey", null);
    assertThat(
            Spark31BigQueryTable.mergeTableAndScanOptions(
                ImmutableMap.of(), new CaseInsensitiveStringMap(scanWithNull)))
        .containsExactly("filter", "id > 1");
  }

  @Test
  public void testMergeTableAndScanOptionsRejectsEnablingViewsForAnyFalsyTableValue() {
    for (String falsyTableValue : Arrays.asList("false", "FALSE", "0", "no", "")) {
      Map<String, String> tableOptions =
          ImmutableMap.of("table", "project.dataset.table", "viewsEnabled", falsyTableValue);

      // Echoing tableOptions back as scanOptions (as Spark's DataFrameReader does) must succeed
      // for all falsy viewsEnabled values recognized by Boolean.valueOf.
      assertThat(
              Spark31BigQueryTable.mergeTableAndScanOptions(
                  tableOptions, new CaseInsensitiveStringMap(tableOptions)))
          .containsExactlyEntriesIn(tableOptions);

      assertThrows(
          IllegalArgumentException.class,
          () ->
              Spark31BigQueryTable.mergeTableAndScanOptions(
                  tableOptions,
                  new CaseInsensitiveStringMap(ImmutableMap.of("viewsEnabled", "true"))));
      assertThrows(
          IllegalArgumentException.class,
          () ->
              Spark31BigQueryTable.mergeTableAndScanOptions(
                  tableOptions,
                  new CaseInsensitiveStringMap(ImmutableMap.of("VIEWSENABLED", "TRUE"))));
      assertThrows(
          IllegalArgumentException.class,
          () ->
              Spark31BigQueryTable.mergeTableAndScanOptions(
                  tableOptions,
                  new CaseInsensitiveStringMap(ImmutableMap.of("viewsEnabled", " true "))));
      assertThrows(
          IllegalArgumentException.class,
          () ->
              Spark31BigQueryTable.mergeTableAndScanOptions(
                  tableOptions,
                  new CaseInsensitiveStringMap(
                      ImmutableMap.of("spark.datasource.bigquery.viewsEnabled", "true"))));
      Map<String, String> scanWithNullViewsEnabled = new HashMap<>();
      scanWithNullViewsEnabled.put("viewsEnabled", null);
      assertThrows(
          IllegalArgumentException.class,
          () ->
              Spark31BigQueryTable.mergeTableAndScanOptions(
                  tableOptions, new CaseInsensitiveStringMap(scanWithNullViewsEnabled)));
    }
  }

  @Test
  public void testNewScanBuilderPreservesTableOptionsOverGlobalSparkSessionConf() {
    SparkSession spark =
        mockSparkSession(
            ImmutableMap.of(),
            ImmutableMap.of(
                "spark.datasource.bigquery.viewsEnabled", "true",
                "spark.datasource.bigquery.optimizedEmptyProjection", "true",
                "spark.datasource.bigquery.readDataFormat", "ARROW"));
    Map<String, String> tableOptions =
        ImmutableMap.of(
            "table", "project.dataset.table",
            "parentProject", "project",
            "viewsEnabled", "false",
            "optimizedEmptyProjection", "false",
            "readDataFormat", "AVRO");
    SparkBigQueryConfig tableConfig =
        SparkBigQueryConfig.from(
            tableOptions,
            ImmutableMap.of(),
            DataSourceVersion.V2,
            spark,
            Optional.of(SPARK_SCHEMA),
            true,
            Optional.empty());

    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.getProjectId()).thenReturn("project");
    when(bigQueryClient.getTable(TABLE_ID)).thenReturn(TABLE);
    ArgumentCaptor<BigQueryClient.ReadTableOptions> readTableOptionsCaptor =
        ArgumentCaptor.forClass(BigQueryClient.ReadTableOptions.class);
    when(bigQueryClient.getReadTable(readTableOptionsCaptor.capture())).thenReturn(TABLE);

    @SuppressWarnings("unchecked")
    UnaryCallable<CreateReadSessionRequest, ReadSession> createCallable = mock(UnaryCallable.class);
    when(createCallable.call(any(CreateReadSessionRequest.class)))
        .thenReturn(
            ReadSession.newBuilder().setName("projects/project/locations/us/sessions/s1").build());
    EnhancedBigQueryReadStub stub = mock(EnhancedBigQueryReadStub.class);
    when(stub.createReadSessionCallable()).thenReturn(createCallable);
    BigQueryReadClient readClient = createMockReadClient(stub);
    BigQueryClientFactory readClientFactory = mock(BigQueryClientFactory.class);
    when(readClientFactory.getBigQueryReadClient()).thenReturn(readClient);

    Injector injector = createInjector(tableConfig, spark, bigQueryClient, readClientFactory);
    Spark31BigQueryTable table = new Spark31BigQueryTable(injector, () -> SPARK_SCHEMA);
    BigQueryDataSourceReaderContext ctx =
        table.createBigQueryDataSourceReaderContext(CaseInsensitiveStringMap.empty());

    assertThat(readTableOptionsCaptor.getValue().viewsEnabled()).isFalse();
    assertThat(ctx.enableBatchRead()).isFalse();
    assertThat(ctx.getTableId()).isEqualTo(TABLE_ID);

    // Verify preserved optimizedEmptyProjection=false actually routes empty projection through
    // Storage Read API rather than BigQuery SQL calculateTableSize().
    ctx.pruneColumns(new StructType());
    assertThat(ctx.planInputPartitionContexts().collect(Collectors.toList())).isEmpty();
    verify(bigQueryClient, never())
        .calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean());
    verify(createCallable).call(any(CreateReadSessionRequest.class));

    // Rejects scan option attempting to re-enable views.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            table.newScanBuilder(
                new CaseInsensitiveStringMap(ImmutableMap.of("viewsEnabled", "true"))));
  }

  @Test
  public void testNewScanBuilderPreservesQueryTableOptionsAndEnforcesStaticPolicy() {
    SparkSession spark =
        mockSparkSession(
            ImmutableMap.of(
                "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "true"),
            ImmutableMap.of(
                "spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "true"));
    Map<String, String> queryTableOptions =
        ImmutableMap.of(
            "query", "SELECT 1 AS id",
            "parentProject", "project",
            "viewsEnabled", "true",
            "materializationDataset", "dataset");
    SparkBigQueryConfig queryConfig =
        SparkBigQueryConfig.from(
            queryTableOptions,
            ImmutableMap.of(),
            DataSourceVersion.V2,
            spark,
            Optional.of(SPARK_SCHEMA),
            true,
            Optional.empty());

    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    ArgumentCaptor<BigQueryClient.ReadTableOptions> readTableOptionsCaptor =
        ArgumentCaptor.forClass(BigQueryClient.ReadTableOptions.class);
    when(bigQueryClient.getReadTable(readTableOptionsCaptor.capture())).thenReturn(TABLE);

    Injector injector =
        createInjector(queryConfig, spark, bigQueryClient, mock(BigQueryClientFactory.class));
    Spark31BigQueryTable queryTable = new Spark31BigQueryTable(injector, () -> SPARK_SCHEMA);

    // Empty scan options on a query-backed table preserve query and viewsEnabled=true.
    queryTable.createBigQueryDataSourceReaderContext(CaseInsensitiveStringMap.empty());
    assertThat(readTableOptionsCaptor.getValue().query()).hasValue("SELECT 1 AS id");
    assertThat(readTableOptionsCaptor.getValue().viewsEnabled()).isTrue();

    // Static SparkConf policy still rejects restricted credential options passed at scan time.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            queryTable.newScanBuilder(
                new CaseInsensitiveStringMap(ImmutableMap.of("gcpAccessToken", "injected"))));
  }

  private static BigQueryReadClient createMockReadClient(EnhancedBigQueryReadStub stub) {
    try {
      BigQueryReadClient client = BigQueryReadClient.create(stub);
      FieldUtils.writeField(
          client,
          "settings",
          BigQueryReadSettings.newBuilder()
              .setEndpoint("localhost:1234")
              .setCredentialsProvider(NoCredentialsProvider.create())
              .build(),
          true);
      return client;
    } catch (IllegalAccessException e) {
      throw new RuntimeException(e);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Injector createInjector(
      SparkBigQueryConfig config,
      SparkSession spark,
      BigQueryClient bigQueryClient,
      BigQueryClientFactory readClientFactory) {
    return Guice.createInjector(
        new AbstractModule() {
          @Override
          protected void configure() {
            bind(SparkBigQueryConfig.class).toInstance(config);
            bind(DataSourceVersion.class).toInstance(DataSourceVersion.V2);
            bind(SparkSession.class).toInstance(spark);
            bind(BigQueryClient.class).toInstance(bigQueryClient);
            bind(BigQueryClientFactory.class).toInstance(readClientFactory);
            bind(BigQueryTracerFactory.class).toInstance(mock(BigQueryTracerFactory.class));
          }
        });
  }

  private static SparkSession mockSparkSession(
      Map<String, String> staticConf, Map<String, String> sessionConf) {
    SparkSession spark = mock(SparkSession.class);
    SparkContext sparkContext = mock(SparkContext.class);
    SQLContext sqlContext = mock(SQLContext.class);
    RuntimeConfig runtimeConfig = mock(RuntimeConfig.class);
    SessionState sessionState = mock(SessionState.class);
    SparkConf sparkConf = new SparkConf(false);
    staticConf.forEach(sparkConf::set);
    SQLConf sqlConf = new SQLConf();

    when(spark.sparkContext()).thenReturn(sparkContext);
    when(spark.sqlContext()).thenReturn(sqlContext);
    when(spark.conf()).thenReturn(runtimeConfig);
    when(spark.sessionState()).thenReturn(sessionState);
    when(spark.version()).thenReturn("3.1.3");
    when(sparkContext.getConf()).thenReturn(sparkConf);
    when(sparkContext.hadoopConfiguration()).thenReturn(new Configuration());
    when(sparkContext.defaultParallelism()).thenReturn(2);
    when(sparkContext.applicationId()).thenReturn("test-app");
    when(sessionState.conf()).thenReturn(sqlConf);
    when(runtimeConfig.getAll())
        .thenReturn(
            JavaConverters.mapAsScalaMapConverter(sessionConf)
                .asScala()
                .toMap(scala.Predef.<scala.Tuple2<String, String>>conforms()));
    return spark;
  }
}
