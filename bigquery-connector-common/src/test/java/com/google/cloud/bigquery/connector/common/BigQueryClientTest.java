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
package com.google.cloud.bigquery.connector.common;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryJobConfiguration.Priority;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.ViewDefinition;
import com.google.cloud.http.HttpTransportOptions;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class BigQueryClientTest {

  @Test
  public void testRestTransportUsesConfiguredHttpTransportFactory() {
    HttpTransport transport = new NetHttpTransport();
    BigQueryOptions options =
        BigQueryOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(
                HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build())
            .build();

    assertThat(BigQueryClient.createRestTransport(options)).isSameInstanceAs(transport);
  }

  @Test
  public void testRestTransportDefaultsToNetHttpTransport() {
    BigQueryOptions options =
        BigQueryOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .build();

    assertThat(BigQueryClient.createRestTransport(options)).isInstanceOf(NetHttpTransport.class);
  }

  @Test
  public void testRestTransportWithHttpTransportOptionsWithoutFactory() {
    BigQueryOptions options =
        BigQueryOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(HttpTransportOptions.newBuilder().setConnectTimeout(1000).build())
            .build();

    assertThat(BigQueryClient.createRestTransport(options)).isInstanceOf(NetHttpTransport.class);
  }

  @Test
  public void testRestClientUsesBigQueryTransport() {
    HttpTransport transport = new NetHttpTransport();
    BigQueryOptions options =
        BigQueryOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(
                HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build())
            .build();

    assertThat(
            BigQueryClient.createRestClient(options.getService())
                .getRequestFactory()
                .getTransport())
        .isSameInstanceAs(transport);
  }

  private static final TableInfo TABLE =
      TableInfo.of(TableId.of("p", "d", "t"), StandardTableDefinition.of(Schema.of()));

  @Test
  public void testTableSizeSqlWithoutSnapshotTime() {
    assertThat(BigQueryClient.createTableSizeSql(TABLE, Optional.of("x > 1"), OptionalLong.empty()))
        .doesNotContain("FOR SYSTEM_TIME");
  }

  @Test
  public void testTableSizeSqlWithSnapshotTime() {
    assertThat(BigQueryClient.createTableSizeSql(TABLE, Optional.empty(), OptionalLong.of(1234L)))
        .contains("`p.d.t` FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(1234)");
    // The clause belongs to the table reference, before the WHERE clause.
    assertThat(
            BigQueryClient.createTableSizeSql(TABLE, Optional.of("x > 1"), OptionalLong.of(1234L)))
        .contains("`p.d.t` FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(1234) WHERE x > 1");
  }

  private static BigQueryClient newClient() {
    BigQueryOptions options =
        BigQueryOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .build();
    return new BigQueryClient(
        options.getService(),
        Optional.empty(),
        Optional.empty(),
        CacheBuilder.newBuilder().build(),
        ImmutableMap.of(),
        Priority.INTERACTIVE,
        Optional.empty(),
        60);
  }

  @Test
  public void testCreateSqlWithoutSnapshotTime() {
    assertThat(
            newClient()
                .createSql(
                    TableId.of("p", "d", "v"),
                    ImmutableList.of("x"),
                    new String[] {"x > 1"},
                    OptionalLong.empty()))
        .isEqualTo("SELECT `x` FROM `p.d.v` WHERE (x > 1)");
  }

  @Test
  public void testCreateSqlWithSnapshotTime() {
    assertThat(
            newClient()
                .createSql(
                    TableId.of("p", "d", "v"),
                    ImmutableList.of(),
                    new String[0],
                    OptionalLong.of(1234L)))
        .isEqualTo("SELECT * FROM `p.d.v` FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(1234)");
  }

  @Test
  public void testCreateSqlWithSnapshotTimeAndFilter() {
    // The clause belongs to the table reference, before the WHERE clause.
    assertThat(
            newClient()
                .createSql(
                    TableId.of("p", "d", "v"),
                    ImmutableList.of("x"),
                    new String[] {"x > 1"},
                    OptionalLong.of(1234L)))
        .isEqualTo(
            "SELECT `x` FROM `p.d.v` FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(1234) WHERE (x > 1)");
  }

  @Test
  public void testTableSizeSqlWithSnapshotTimeIgnoresViews() {
    TableInfo view = TableInfo.of(TableId.of("p", "d", "v"), ViewDefinition.of("SELECT 1"));
    assertThat(
            BigQueryClient.createTableSizeSql(view, Optional.of("x > 1"), OptionalLong.of(1234L)))
        .doesNotContain("FOR SYSTEM_TIME");
  }

  private static final String QUERY = "SELECT * FROM `p.d.v`";

  private static void materializeQuery(BigQueryClient client) {
    client.materializeQueryToTable(QUERY, 60, QueryParameterHelper.none(), Optional.empty());
  }

  private static void materializeQueryWithLabels(BigQueryClient client) {
    client.materializeQueryToTable(
        QUERY, 60, ImmutableMap.of("label", "value"), QueryParameterHelper.none());
  }

  private static void materializeView(BigQueryClient client) {
    client.materializeViewToTable(QUERY, 60);
  }

  private static BigQueryClient createClient(
      BigQuery bigQuery,
      Optional<String> materializationProject,
      Optional<String> materializationDataset,
      boolean alwaysUseAnonymousMaterializationDataset) {
    when(bigQuery.getOptions())
        .thenReturn(
            BigQueryOptions.newBuilder()
                .setProjectId("test-project")
                .setCredentials(NoCredentials.getInstance())
                .build());
    return new BigQueryClient(
        bigQuery,
        materializationProject,
        materializationDataset,
        alwaysUseAnonymousMaterializationDataset,
        CacheBuilder.newBuilder().build(),
        ImmutableMap.of(),
        Priority.INTERACTIVE,
        Optional.empty(),
        60);
  }

  /** Returns the destination table of the materialization job, or null for an anonymous table. */
  private static TableId materializationDestinationTable(
      Optional<String> materializationProject,
      Optional<String> materializationDataset,
      boolean alwaysUseAnonymousMaterializationDataset,
      Consumer<BigQueryClient> materialization) {
    return materializationDestinationTable(
        bigQuery ->
            createClient(
                bigQuery,
                materializationProject,
                materializationDataset,
                alwaysUseAnonymousMaterializationDataset),
        materialization);
  }

  private static TableId materializationDestinationTable(
      Function<BigQuery, BigQueryClient> clientFactory, Consumer<BigQueryClient> materialization) {
    BigQuery bigQuery = mock(BigQuery.class);
    // Fail the job submission, since these tests only check the submitted job configuration.
    when(bigQuery.create(any(JobInfo.class))).thenThrow(new IllegalStateException("submitted"));
    BigQueryClient client = clientFactory.apply(bigQuery);

    assertThrows(BigQueryConnectorException.class, () -> materialization.accept(client));

    ArgumentCaptor<JobInfo> jobInfo = ArgumentCaptor.forClass(JobInfo.class);
    verify(bigQuery).create(jobInfo.capture());
    QueryJobConfiguration configuration = jobInfo.getValue().getConfiguration();
    assertThat(configuration.getQuery()).isEqualTo(QUERY);
    return configuration.getDestinationTable();
  }

  @Test
  public void testQueryMaterializationWithoutMaterializationDatasetUsesAnonymousTable() {
    assertThat(
            materializationDestinationTable(
                Optional.of("mp"), Optional.empty(), false, BigQueryClientTest::materializeQuery))
        .isNull();
  }

  @Test
  public void testQueryMaterializationUsesMaterializationDataset() {
    TableId tableId =
        materializationDestinationTable(
            Optional.empty(), Optional.of("md"), false, BigQueryClientTest::materializeQuery);

    assertThat(tableId.getProject()).isNull();
    assertThat(tableId.getDataset()).isEqualTo("md");
    assertThat(tableId.getTable()).startsWith("_bqc_");
  }

  @Test
  public void testQueryMaterializationUsesMaterializationProjectAndDataset() {
    TableId tableId =
        materializationDestinationTable(
            Optional.of("mp"),
            Optional.of("md"),
            false,
            BigQueryClientTest::materializeQueryWithLabels);

    assertThat(tableId.getProject()).isEqualTo("mp");
    assertThat(tableId.getDataset()).isEqualTo("md");
    assertThat(tableId.getTable()).startsWith("_bqc_");
  }

  @Test
  public void testQueryMaterializationWithAlwaysUseAnonymousMaterializationDataset() {
    assertThat(
            materializationDestinationTable(
                Optional.of("mp"), Optional.of("md"), true, BigQueryClientTest::materializeQuery))
        .isNull();
    assertThat(
            materializationDestinationTable(
                Optional.of("mp"),
                Optional.of("md"),
                true,
                BigQueryClientTest::materializeQueryWithLabels))
        .isNull();
  }

  @Test
  public void testViewMaterializationWithoutMaterializationDatasetUsesAnonymousTable() {
    assertThat(
            materializationDestinationTable(
                Optional.of("mp"), Optional.empty(), false, BigQueryClientTest::materializeView))
        .isNull();
  }

  @Test
  public void testViewMaterializationUsesMaterializationDatasetInClientProject() {
    TableId tableId =
        materializationDestinationTable(
            Optional.empty(), Optional.of("md"), false, BigQueryClientTest::materializeView);

    // A table ID without a project is created in the BigQuery client's project, not the view's.
    assertThat(tableId.getProject()).isNull();
    assertThat(tableId.getDataset()).isEqualTo("md");
    assertThat(tableId.getTable()).startsWith("_bqc_");
  }

  @Test
  public void testViewMaterializationUsesMaterializationProjectAndDataset() {
    TableId tableId =
        materializationDestinationTable(
            Optional.of("mp"), Optional.of("md"), false, BigQueryClientTest::materializeView);

    assertThat(tableId.getProject()).isEqualTo("mp");
    assertThat(tableId.getDataset()).isEqualTo("md");
    assertThat(tableId.getTable()).startsWith("_bqc_");
  }

  @Test
  public void testViewMaterializationWithAlwaysUseAnonymousMaterializationDataset() {
    assertThat(
            materializationDestinationTable(
                Optional.of("mp"), Optional.of("md"), true, BigQueryClientTest::materializeView))
        .isNull();
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testDeprecatedViewMaterializationIgnoresViewId() {
    TableId tableId =
        materializationDestinationTable(
            Optional.empty(),
            Optional.of("md"),
            false,
            client ->
                client.materializeViewToTable(
                    QUERY, TableId.of("view-project", "view_dataset", "v"), 60));

    assertThat(tableId.getProject()).isNull();
    assertThat(tableId.getDataset()).isEqualTo("md");
    assertThat(tableId.getTable()).startsWith("_bqc_");
  }

  @Test
  public void testConstructorWithoutAlwaysUseAnonymousOptionUsesMaterializationDataset() {
    TableId tableId =
        materializationDestinationTable(
            bigQuery -> {
              when(bigQuery.getOptions())
                  .thenReturn(
                      BigQueryOptions.newBuilder()
                          .setProjectId("test-project")
                          .setCredentials(NoCredentials.getInstance())
                          .build());
              return new BigQueryClient(
                  bigQuery,
                  Optional.of("mp"),
                  Optional.of("md"),
                  CacheBuilder.newBuilder().build(),
                  ImmutableMap.of(),
                  Priority.INTERACTIVE,
                  Optional.empty(),
                  60);
            },
            BigQueryClientTest::materializeQuery);

    assertThat(tableId.getProject()).isEqualTo("mp");
    assertThat(tableId.getDataset()).isEqualTo("md");
    assertThat(tableId.getTable()).startsWith("_bqc_");
  }

  @Test
  public void testTempTableIdForWritesIgnoresAlwaysUseAnonymousMaterializationDataset() {
    BigQueryClient client =
        createClient(mock(BigQuery.class), Optional.of("mp"), Optional.of("md"), true);

    TableId tempTableId = client.createTempTableId(TableId.of("p", "d", "t"));

    assertThat(tempTableId.getProject()).isEqualTo("mp");
    assertThat(tempTableId.getDataset()).isEqualTo("md");
    assertThat(tempTableId.getTable()).matches("t\\d+");
  }
}
