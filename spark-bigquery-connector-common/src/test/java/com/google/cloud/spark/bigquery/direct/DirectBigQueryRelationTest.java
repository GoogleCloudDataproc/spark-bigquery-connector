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
package com.google.cloud.spark.bigquery.direct;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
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
import com.google.cloud.bigquery.storage.v1.ReadStream;
import com.google.cloud.bigquery.storage.v1.stub.EnhancedBigQueryReadStub;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.sources.GreaterThan;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class DirectBigQueryRelationTest {

  private static final TableId TABLE_ID = TableId.of("project", "dataset", "table");
  private static final TableInfo TABLE =
      TableInfo.of(
          TABLE_ID,
          StandardTableDefinition.of(
              Schema.of(
                  Field.of("payload", LegacySQLTypeName.STRING),
                  Field.of("id", LegacySQLTypeName.INTEGER))));

  private static SparkSession spark;

  @BeforeClass
  public static void startSpark() {
    spark =
        SparkSession.builder()
            .master("local[1]")
            .appName(DirectBigQueryRelationTest.class.getName())
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .getOrCreate();
  }

  @Test
  public void testEmptyProjectionWithRawFilterOptionUsesStorageReadApiInsteadOfSqlCount() {
    String sqlInjectionFilter =
        "IF(TRUE, ERROR((SELECT TO_JSON_STRING(t) FROM `other_proj.restricted_ds.secrets` t LIMIT"
            + " 1)), TRUE)";
    SparkBigQueryConfig config =
        createConfig(
            ImmutableMap.of(
                "table", "project.dataset.table",
                "parentProject", "project",
                "filter", sqlInjectionFilter,
                "optimizedEmptyProjection", "true",
                "enableReadSessionCaching", "false"));
    BigQueryClient bigQueryClient = mockBigQueryClient();
    UnaryCallable<CreateReadSessionRequest, ReadSession> createCallable =
        mockCreateReadSessionCallable("s1");
    BigQueryReadClient readClient = createReadClient(createCallable);
    BigQueryClientFactory readClientFactory = mock(BigQueryClientFactory.class);
    when(readClientFactory.getBigQueryReadClient()).thenReturn(readClient);

    DirectBigQueryRelation relation =
        new DirectBigQueryRelation(
            config,
            TABLE,
            bigQueryClient,
            readClientFactory,
            mock(BigQueryTracerFactory.class),
            spark.sqlContext());

    DirectBigQueryRelation.emptyRowRDDsCreated = 0;
    relation.buildScan(new String[0], new Filter[0]);

    assertThat(DirectBigQueryRelation.emptyRowRDDsCreated).isEqualTo(0);
    verify(bigQueryClient, never()).calculateTableSize(any(TableInfo.class), any(), any());
    verify(bigQueryClient, never()).calculateTableSize(any(TableId.class), any(), any());
    ArgumentCaptor<CreateReadSessionRequest> requestCaptor =
        ArgumentCaptor.forClass(CreateReadSessionRequest.class);
    verify(createCallable).call(requestCaptor.capture());
    assertThat(requestCaptor.getValue().getReadSession().getReadOptions().getSelectedFieldsList())
        .containsExactly("id");
    assertThat(requestCaptor.getValue().getReadSession().getReadOptions().getRowRestriction())
        .isEqualTo("(" + sqlInjectionFilter + ")");
  }

  @Test
  public void testEmptyProjectionWithCombineFiltersFalseAndBlankFilterAvoidsSqlCount() {
    for (Map<String, String> options :
        Arrays.<Map<String, String>>asList(
            ImmutableMap.of(
                "table", "project.dataset.table",
                "parentProject", "project",
                "filter", "id > 1",
                "combinePushedDownFilters", "false",
                "enableReadSessionCaching", "false"),
            ImmutableMap.of(
                "table", "project.dataset.table",
                "parentProject", "project",
                "filter", "   ",
                "enableReadSessionCaching", "false"),
            ImmutableMap.of(
                "table", "project.dataset.table",
                "parentProject", "project",
                "optimizedEmptyProjection", "false",
                "enableReadSessionCaching", "false"))) {
      SparkBigQueryConfig config = createConfig(options);
      BigQueryClient bigQueryClient = mockBigQueryClient();
      UnaryCallable<CreateReadSessionRequest, ReadSession> createCallable =
          mockCreateReadSessionCallable("s2");
      BigQueryReadClient readClient = createReadClient(createCallable);
      BigQueryClientFactory readClientFactory = mock(BigQueryClientFactory.class);
      when(readClientFactory.getBigQueryReadClient()).thenReturn(readClient);

      DirectBigQueryRelation relation =
          new DirectBigQueryRelation(
              config,
              TABLE,
              bigQueryClient,
              readClientFactory,
              mock(BigQueryTracerFactory.class),
              spark.sqlContext());

      DirectBigQueryRelation.emptyRowRDDsCreated = 0;
      relation.buildScan(new String[0], new Filter[0]);

      assertThat(DirectBigQueryRelation.emptyRowRDDsCreated).isEqualTo(0);
      verify(bigQueryClient, never()).calculateTableSize(any(TableInfo.class), any(), any());
      verify(createCallable).call(any(CreateReadSessionRequest.class));
    }
  }

  @Test
  public void testEmptyProjectionWithOnlySparkPushedFilterStillUsesOptimizedSqlCount() {
    SparkBigQueryConfig config =
        createConfig(
            ImmutableMap.of(
                "table", "project.dataset.table",
                "parentProject", "project",
                "optimizedEmptyProjection", "true"));
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.calculateTableSize(
            eq(TABLE), eq(Optional.of("(`id` > 5)")), eq(OptionalLong.empty())))
        .thenReturn(42L);
    BigQueryClientFactory readClientFactory = mock(BigQueryClientFactory.class);

    DirectBigQueryRelation relation =
        new DirectBigQueryRelation(
            config,
            TABLE,
            bigQueryClient,
            readClientFactory,
            mock(BigQueryTracerFactory.class),
            spark.sqlContext());

    DirectBigQueryRelation.emptyRowRDDsCreated = 0;
    relation.buildScan(new String[0], new Filter[] {GreaterThan.apply("id", 5)});

    assertThat(DirectBigQueryRelation.emptyRowRDDsCreated).isEqualTo(1);
    verify(bigQueryClient)
        .calculateTableSize(eq(TABLE), eq(Optional.of("(`id` > 5)")), eq(OptionalLong.empty()));
    verify(readClientFactory, never()).getBigQueryReadClient();
  }

  private static BigQueryClient mockBigQueryClient() {
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.getProjectId()).thenReturn("project");
    when(bigQueryClient.getTable(TABLE_ID)).thenReturn(TABLE);
    return bigQueryClient;
  }

  @SuppressWarnings("unchecked")
  private static UnaryCallable<CreateReadSessionRequest, ReadSession> mockCreateReadSessionCallable(
      String sessionId) {
    UnaryCallable<CreateReadSessionRequest, ReadSession> createCallable = mock(UnaryCallable.class);
    String sessionName = "projects/project/locations/us/sessions/" + sessionId;
    when(createCallable.call(any(CreateReadSessionRequest.class)))
        .thenReturn(
            ReadSession.newBuilder()
                .setName(sessionName)
                .addStreams(ReadStream.newBuilder().setName(sessionName + "/streams/0"))
                .build());
    return createCallable;
  }

  private static BigQueryReadClient createReadClient(
      UnaryCallable<CreateReadSessionRequest, ReadSession> createCallable) {
    EnhancedBigQueryReadStub stub = mock(EnhancedBigQueryReadStub.class);
    when(stub.createReadSessionCallable()).thenReturn(createCallable);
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

  private static SparkBigQueryConfig createConfig(Map<String, String> options) {
    return SparkBigQueryConfig.from(
        options,
        ImmutableMap.of(),
        new Configuration(),
        ImmutableMap.of(),
        2,
        new SQLConf(),
        spark.version(),
        Optional.empty(),
        /* tableIsMandatory= */ true);
  }
}
