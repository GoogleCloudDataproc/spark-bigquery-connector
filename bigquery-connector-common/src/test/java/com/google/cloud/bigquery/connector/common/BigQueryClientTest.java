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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.ExternalTableDefinition;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryJobConfiguration.Priority;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.ViewDefinition;
import com.google.cloud.http.HttpTransportOptions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.Before;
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

  private static final TableId TABLE_ID = TableId.of("project", "dataset", "table");
  private static final Schema SCHEMA = Schema.of(Field.of("name", StandardSQLTypeName.STRING));
  private static final long METADATA_ROW_COUNT = 42L;
  private static final long QUERY_ROW_COUNT = 7L;

  private BigQuery bigQuery;
  private BigQueryClient bigQueryClient;

  @Before
  public void setUp() throws Exception {
    bigQuery = mock(BigQuery.class);
    when(bigQuery.getOptions())
        .thenReturn(
            BigQueryOptions.newBuilder()
                .setProjectId("parent-project")
                .setCredentials(NoCredentials.getInstance())
                .build());
    TableResult countResult = mock(TableResult.class);
    when(countResult.iterateAll())
        .thenReturn(
            ImmutableList.of(
                FieldValueList.of(
                    ImmutableList.of(
                        FieldValue.of(
                            FieldValue.Attribute.PRIMITIVE, String.valueOf(QUERY_ROW_COUNT))))));
    when(bigQuery.query(any(QueryJobConfiguration.class))).thenReturn(countResult);

    bigQueryClient =
        client(
            bigQuery,
            /* materializationDataset= */ Optional.empty(),
            /* callerIdentity= */ Optional.empty(),
            /* cacheExpirationTimeInMinutes= */ 0);
  }

  @Test
  public void testCalculateTableSizeUsesMetadataWhenAllowed() throws Exception {
    long size =
        bigQueryClient.calculateTableSize(
            nativeTable(), Optional.empty(), OptionalLong.empty(), true);

    assertThat(size).isEqualTo(METADATA_ROW_COUNT);
    verify(bigQuery, never()).query(any(QueryJobConfiguration.class));
  }

  @Test
  public void testCalculateTableSizeRunsQueryByDefault() throws Exception {
    assertThat(
            bigQueryClient.calculateTableSize(
                nativeTable(), Optional.empty(), OptionalLong.empty(), false))
        .isEqualTo(QUERY_ROW_COUNT);
    assertThat(
            bigQueryClient.calculateTableSize(
                nativeTable(), Optional.empty(), OptionalLong.empty()))
        .isEqualTo(QUERY_ROW_COUNT);
  }

  @Test
  public void testCalculateTableSizeRunsQueryWithFilterEvenWhenMetadataAllowed() throws Exception {
    long size =
        bigQueryClient.calculateTableSize(
            nativeTable(), Optional.of("name = 'a'"), OptionalLong.empty(), true);

    assertThat(size).isEqualTo(QUERY_ROW_COUNT);
    ArgumentCaptor<QueryJobConfiguration> queryCaptor =
        ArgumentCaptor.forClass(QueryJobConfiguration.class);
    verify(bigQuery).query(queryCaptor.capture());
    assertThat(queryCaptor.getValue().getQuery()).contains("WHERE name = 'a'");
  }

  @Test
  public void testCalculateTableSizeRunsQueryWithSnapshotTimeEvenWhenMetadataAllowed()
      throws Exception {
    long size =
        bigQueryClient.calculateTableSize(
            nativeTable(), Optional.empty(), OptionalLong.of(1234L), true);

    assertThat(size).isEqualTo(QUERY_ROW_COUNT);
    ArgumentCaptor<QueryJobConfiguration> queryCaptor =
        ArgumentCaptor.forClass(QueryJobConfiguration.class);
    verify(bigQuery).query(queryCaptor.capture());
    assertThat(queryCaptor.getValue().getQuery())
        .contains("FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(1234)");
  }

  @Test
  public void testCalculateTableSizeRunsQueryWhenMetadataRowCountMissing() throws Exception {
    TableInfo table =
        TableInfo.of(TABLE_ID, StandardTableDefinition.newBuilder().setSchema(SCHEMA).build());

    assertThat(
            bigQueryClient.calculateTableSize(table, Optional.empty(), OptionalLong.empty(), true))
        .isEqualTo(QUERY_ROW_COUNT);
  }

  @Test
  public void testCalculateTableSizeRunsQueryForNonNativeTablesEvenWhenMetadataAllowed()
      throws Exception {
    TableInfo externalTable =
        TableInfo.of(
            TABLE_ID,
            ExternalTableDefinition.of("gs://bucket/data.csv", SCHEMA, FormatOptions.csv()));
    TableInfo view = TableInfo.of(TABLE_ID, ViewDefinition.of("SELECT 1 AS name"));

    assertThat(
            bigQueryClient.calculateTableSize(
                externalTable, Optional.empty(), OptionalLong.empty(), true))
        .isEqualTo(QUERY_ROW_COUNT);
    assertThat(
            bigQueryClient.calculateTableSize(view, Optional.empty(), OptionalLong.empty(), true))
        .isEqualTo(QUERY_ROW_COUNT);
  }

  private static TableInfo nativeTable() {
    return TableInfo.of(
        TABLE_ID,
        StandardTableDefinition.newBuilder()
            .setSchema(SCHEMA)
            .setNumRows(METADATA_ROW_COUNT)
            .build());
  }

  private static final String QUERY = "SELECT * FROM `p.d.t` WHERE tenant = @tenant";
  private static final BigQueryCallerIdentity IDENTITY_A =
      ReadSessionCreatorTest.identityForToken("token-a");
  private static final BigQueryCallerIdentity IDENTITY_B =
      ReadSessionCreatorTest.identityForToken("token-b");

  private final List<QueryJobConfiguration> queryJobs =
      Collections.synchronizedList(new ArrayList<>());
  private final Cache<DestinationTableCacheKey, CachedEntry<TableInfo>> cache =
      CacheBuilder.newBuilder().build();
  private final FakeTicker ticker = new FakeTicker();

  private BigQuery mockBigQuery(String projectId, Optional<String> location) {
    return mockBigQuery(projectId, location, Optional.empty());
  }

  private BigQuery mockBigQuery(
      String projectId, Optional<String> location, Optional<String> host) {
    BigQuery bigQuery = mock(BigQuery.class);
    BigQueryOptions.Builder options =
        BigQueryOptions.newBuilder()
            .setProjectId(projectId)
            .setCredentials(NoCredentials.getInstance());
    location.ifPresent(options::setLocation);
    host.ifPresent(options::setHost);
    when(bigQuery.getOptions()).thenReturn(options.build());
    when(bigQuery.create(any(JobInfo.class)))
        .thenAnswer(invocation -> runQueryJob(invocation.getArgument(0)));
    when(bigQuery.getTable(any(TableId.class)))
        .thenAnswer(invocation -> mockTable(invocation.getArgument(0)));
    when(bigQuery.update(any(TableInfo.class))).thenAnswer(invocation -> invocation.getArgument(0));
    return bigQuery;
  }

  /** Simulates a query job writing to its destination table, or to a generated one. */
  private Job runQueryJob(JobInfo jobInfo) throws InterruptedException {
    QueryJobConfiguration configuration = jobInfo.getConfiguration();
    queryJobs.add(configuration);
    TableId destination =
        configuration.getDestinationTable() != null
            ? configuration.getDestinationTable()
            : TableId.of("anonymous", "_anonymous", "result" + queryJobs.size());
    Job completedJob = mock(Job.class);
    when(completedJob.getStatus()).thenReturn(mock(JobStatus.class));
    when(completedJob.isDone()).thenReturn(true);
    when(completedJob.<QueryJobConfiguration>getConfiguration())
        .thenReturn(configuration.toBuilder().setDestinationTable(destination).build());
    Job job = mock(Job.class);
    when(job.waitFor(any())).thenReturn(completedJob);
    return job;
  }

  private static Table mockTable(TableId tableId) {
    Table table = mock(Table.class);
    when(table.getTableId()).thenReturn(tableId);
    when(table.getCreationTime()).thenReturn(0L);
    Table.Builder builder = mock(Table.Builder.class);
    when(table.toBuilder()).thenReturn(builder);
    when(builder.setExpirationTime(anyLong())).thenReturn(builder);
    when(builder.build()).thenReturn(table);
    return table;
  }

  private BigQueryClient client(
      BigQuery bigQuery,
      Optional<String> materializationDataset,
      Optional<BigQueryCallerIdentity> callerIdentity,
      int cacheExpirationTimeInMinutes) {
    return client(
        bigQuery,
        Optional.empty(),
        materializationDataset,
        callerIdentity,
        cacheExpirationTimeInMinutes);
  }

  private BigQueryClient client(
      BigQuery bigQuery,
      Optional<String> materializationProject,
      Optional<String> materializationDataset,
      Optional<BigQueryCallerIdentity> callerIdentity,
      int cacheExpirationTimeInMinutes) {
    return new BigQueryClient(
        bigQuery,
        materializationProject,
        materializationDataset,
        ImmutableMap.of(),
        Priority.INTERACTIVE,
        Optional.empty(),
        60,
        callerIdentity,
        cacheExpirationTimeInMinutes,
        cache,
        ticker);
  }

  private BigQueryClient client(BigQueryCallerIdentity callerIdentity, int ttl) {
    return client(
        mockBigQuery("project", Optional.empty()),
        Optional.empty(),
        Optional.of(callerIdentity),
        ttl);
  }

  private static QueryParameterHelper tenant(String tenant) {
    return QueryParameterHelper.named(
        ImmutableMap.of("tenant", QueryParameterValue.string(tenant)));
  }

  private static TableInfo materialize(BigQueryClient client, QueryParameterHelper parameters) {
    return client.materializeQueryToTable(QUERY, 60, parameters, Optional.empty());
  }

  @Test
  public void testMaterializedQueryIsReusedByTheSameCaller() {
    BigQueryClient client = client(IDENTITY_A, 15);

    TableInfo first = materialize(client, tenant("a"));

    assertThat(materialize(client, tenant("a"))).isSameInstanceAs(first);
    assertThat(materialize(client(IDENTITY_A, 15), tenant("a"))).isSameInstanceAs(first);
    assertThat(queryJobs).hasSize(1);
  }

  @Test
  public void testMaterializedQueryIsScopedByCallerIdentity() {
    TableInfo tableA = materialize(client(IDENTITY_A, 15), tenant("a"));
    TableInfo tableB = materialize(client(IDENTITY_B, 15), tenant("a"));

    assertThat(tableB).isNotSameInstanceAs(tableA);
    assertThat(tableB.getTableId()).isNotEqualTo(tableA.getTableId());
    assertThat(queryJobs).hasSize(2);
  }

  @Test
  public void testQueryParametersArePartOfTheKey() {
    BigQueryClient client = client(IDENTITY_A, 15);

    TableInfo tenantA = materialize(client, tenant("a"));
    TableInfo tenantB = materialize(client, tenant("b"));
    TableInfo positional =
        materialize(
            client,
            QueryParameterHelper.positional(ImmutableList.of(QueryParameterValue.string("a"))));

    assertThat(tenantB).isNotSameInstanceAs(tenantA);
    assertThat(positional).isNotSameInstanceAs(tenantA);
    assertThat(materialize(client, tenant("a"))).isSameInstanceAs(tenantA);
    assertThat(queryJobs).hasSize(3);
    assertThat(queryJobs.get(1).getNamedParameters().get("tenant").getValue()).isEqualTo("b");
  }

  @Test
  public void testWhereTheQueryRunsAndIsWrittenIsPartOfTheKey() {
    Optional<BigQueryCallerIdentity> identity = Optional.of(IDENTITY_A);
    TableInfo reference =
        materialize(
            client(mockBigQuery("project", Optional.empty()), Optional.empty(), identity, 15),
            tenant("a"));

    TableInfo otherProject =
        materialize(
            client(mockBigQuery("other", Optional.empty()), Optional.empty(), identity, 15),
            tenant("a"));
    TableInfo otherLocation =
        materialize(
            client(mockBigQuery("project", Optional.of("EU")), Optional.empty(), identity, 15),
            tenant("a"));
    TableInfo otherHost =
        materialize(
            client(
                mockBigQuery(
                    "project", Optional.empty(), Optional.of("https://bigquery.example.com")),
                Optional.empty(),
                identity,
                15),
            tenant("a"));
    TableInfo materializationDataset =
        materialize(
            client(mockBigQuery("project", Optional.empty()), Optional.of("tmp"), identity, 15),
            tenant("a"));
    TableInfo materializationProject =
        materialize(
            client(
                mockBigQuery("project", Optional.empty()),
                Optional.of("other"),
                Optional.of("tmp"),
                identity,
                15),
            tenant("a"));
    BigQueryClient client =
        client(mockBigQuery("project", Optional.empty()), Optional.empty(), identity, 15);
    TableInfo kmsKey =
        client.materializeQueryToTable(QUERY, 60, tenant("a"), Optional.of("projects/p/key"));
    TableInfo expiration = client.materializeQueryToTable(QUERY, 30, tenant("a"), Optional.empty());

    assertThat(
            ImmutableList.of(
                otherProject,
                otherLocation,
                otherHost,
                materializationDataset,
                materializationProject,
                kmsKey,
                expiration))
        .doesNotContain(reference);
    assertThat(materializationProject).isNotSameInstanceAs(materializationDataset);
    assertThat(materializationDataset.getTableId().getDataset()).isEqualTo("tmp");
    assertThat(materializationProject.getTableId().getProject()).isEqualTo("other");
    assertThat(queryJobs).hasSize(8);
  }

  @Test
  public void testMaterializedViewIsScopedByCallerIdentity() {
    TableId view = TableId.of("p", "d", "v");
    String sql = "SELECT * FROM `p.d.v`";

    TableInfo tableA = client(IDENTITY_A, 15).materializeViewToTable(sql, view, 60);
    TableInfo tableB = client(IDENTITY_B, 15).materializeViewToTable(sql, view, 60);

    assertThat(tableB).isNotSameInstanceAs(tableA);
    assertThat(client(IDENTITY_A, 15).materializeViewToTable(sql, view, 60))
        .isSameInstanceAs(tableA);
    assertThat(queryJobs).hasSize(2);
  }

  @Test
  public void testCacheIsBypassedWithoutCallerIdentity() {
    BigQueryClient client =
        client(mockBigQuery("project", Optional.empty()), Optional.empty(), Optional.empty(), 15);

    TableInfo first = materialize(client, tenant("a"));

    assertThat(materialize(client, tenant("a"))).isNotSameInstanceAs(first);
    assertThat(queryJobs).hasSize(2);
    assertThat(cache.size()).isEqualTo(0);
  }

  @Test
  public void testCacheIsBypassedWhenTheTimeToLiveIsZero() {
    BigQueryClient client = client(IDENTITY_A, 0);

    TableInfo first = materialize(client, tenant("a"));

    assertThat(materialize(client, tenant("a"))).isNotSameInstanceAs(first);
    assertThat(queryJobs).hasSize(2);
    assertThat(cache.size()).isEqualTo(0);
  }

  @Test
  public void testEachClientAppliesItsOwnTimeToLive() {
    BigQueryClient oneMinute = client(IDENTITY_A, 1);
    BigQueryClient fiveMinutes = client(IDENTITY_A, 5);

    // A short time to live of the first client does not limit the others.
    TableInfo first = materialize(oneMinute, tenant("a"));
    ticker.advance(2, TimeUnit.MINUTES);
    assertThat(materialize(fiveMinutes, tenant("a"))).isSameInstanceAs(first);
    // But each client only accepts results younger than its own time to live.
    TableInfo second = materialize(oneMinute, tenant("a"));
    assertThat(second).isNotSameInstanceAs(first);
    ticker.advance(5, TimeUnit.MINUTES);
    TableInfo third = materialize(fiveMinutes, tenant("a"));
    assertThat(third).isNotSameInstanceAs(second);
    assertThat(queryJobs).hasSize(3);
    assertThat(cache.size()).isEqualTo(1);
  }

  @Test
  public void testConcurrentCallersShareOneMaterialization() throws Exception {
    BigQuery bigQuery = mockBigQuery("project", Optional.empty());
    when(bigQuery.create(any(JobInfo.class)))
        .thenAnswer(
            invocation -> {
              Thread.sleep(200);
              return runQueryJob(invocation.getArgument(0));
            });
    BigQueryClient client = client(bigQuery, Optional.empty(), Optional.of(IDENTITY_A), 15);
    int threads = 8;
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    try {
      CountDownLatch start = new CountDownLatch(1);
      List<Future<TableInfo>> results = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        results.add(
            executor.submit(
                () -> {
                  start.await();
                  return materialize(client, tenant("a"));
                }));
      }
      start.countDown();
      TableInfo first = results.get(0).get(10, TimeUnit.SECONDS);
      for (Future<TableInfo> result : results) {
        assertThat(result.get(10, TimeUnit.SECONDS)).isSameInstanceAs(first);
      }
    } finally {
      executor.shutdownNow();
    }
    assertThat(queryJobs).hasSize(1);
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testDeprecatedConstructorDoesNotCache() {
    Cache<String, TableInfo> legacyCache = CacheBuilder.newBuilder().build();
    BigQueryClient client =
        new BigQueryClient(
            mockBigQuery("project", Optional.empty()),
            Optional.empty(),
            Optional.empty(),
            legacyCache,
            ImmutableMap.of(),
            Priority.INTERACTIVE,
            Optional.empty(),
            60);

    TableInfo first = materialize(client, tenant("a"));

    assertThat(materialize(client, tenant("a"))).isNotSameInstanceAs(first);
    assertThat(client.getCallerIdentity()).isEmpty();
    assertThat(legacyCache.size()).isEqualTo(0);
    assertThat(queryJobs).hasSize(2);
  }

  @Test
  public void testFailedMaterializationIsNotCached() {
    BigQuery bigQuery = mockBigQuery("project", Optional.empty());
    when(bigQuery.create(any(JobInfo.class)))
        .thenThrow(new IllegalStateException("boom"))
        .thenAnswer(invocation -> runQueryJob(invocation.getArgument(0)));
    BigQueryClient client = client(bigQuery, Optional.empty(), Optional.of(IDENTITY_A), 15);

    BigQueryConnectorException e =
        org.junit.Assert.assertThrows(
            BigQueryConnectorException.class, () -> materialize(client, tenant("a")));

    assertThat(e.getErrorCode())
        .isEqualTo(BigQueryErrorCode.BIGQUERY_VIEW_DESTINATION_TABLE_CREATION_FAILED);
    assertThat(e).hasCauseThat().isInstanceOf(IllegalStateException.class);
    assertThat(cache.size()).isEqualTo(0);
    assertThat(materialize(client, tenant("a"))).isNotNull();
    assertThat(queryJobs).hasSize(1);
  }
}
