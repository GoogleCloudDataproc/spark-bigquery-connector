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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Clustering;
import com.google.cloud.bigquery.EncryptionConfiguration;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.LoadJobConfiguration;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryJobConfiguration.Priority;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.RangePartitioning;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.bigquery.ViewDefinition;
import com.google.cloud.bigquery.connector.common.BigQueryClient.LoadDataOptions;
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

  private static final TableId TABLE_ID = TableId.of("project", "dataset", "table");
  private static final TableId TEMP_TABLE_ID = TableId.of("project", "dataset", "temporary");
  private static final Schema SCHEMA =
      Schema.of(
          Field.of("event_ts", LegacySQLTypeName.TIMESTAMP),
          Field.of("other_ts", LegacySQLTypeName.TIMESTAMP),
          Field.of("range_key", LegacySQLTypeName.INTEGER),
          Field.of("cluster_key", LegacySQLTypeName.STRING));

  @Test
  public void loadDataIntoTable_preCreatesRangePartitionedTableAndIgnoresTimeOptions()
      throws InterruptedException {
    BigQuery bigQuery = mockLoadBigQuery();
    when(bigQuery.getTable(TABLE_ID)).thenReturn(null);
    BigQueryClient client = client(bigQuery, Optional.empty(), Optional.empty(), 15);
    LoadDataOptions options =
        loadDataOptions(
            "range_key",
            TimePartitioning.Type.DAY,
            range(0, 100, 10),
            86_400_000L,
            true,
            "cluster_key");
    when(options.getKmsKeyName())
        .thenReturn(Optional.of("projects/p/locations/l/keyRings/r/cryptoKeys/k"));

    client.loadDataIntoTable(
        options,
        ImmutableList.of("gs://bucket/data.parquet"),
        FormatOptions.parquet(),
        JobInfo.WriteDisposition.WRITE_TRUNCATE,
        Optional.of(SCHEMA),
        TABLE_ID,
        /* applyDestinationTableLayoutOptions= */ true);

    ArgumentCaptor<TableInfo> createdTableCaptor = ArgumentCaptor.forClass(TableInfo.class);
    verify(bigQuery).create(createdTableCaptor.capture());
    TableInfo created = createdTableCaptor.getValue();
    RangePartitioning expectedRange =
        RangePartitioning.newBuilder().setField("range_key").setRange(range(0, 100, 10)).build();
    Clustering expectedClustering =
        Clustering.newBuilder().setFields(ImmutableList.of("cluster_key")).build();
    assertThat(created.getTableId()).isEqualTo(TABLE_ID);
    assertThat(created.getRequirePartitionFilter()).isTrue();
    assertThat(created.getEncryptionConfiguration())
        .isEqualTo(
            EncryptionConfiguration.newBuilder()
                .setKmsKeyName("projects/p/locations/l/keyRings/r/cryptoKeys/k")
                .build());
    StandardTableDefinition definition = created.getDefinition();
    assertThat(definition.getSchema()).isEqualTo(SCHEMA);
    assertThat(definition.getRangePartitioning()).isEqualTo(expectedRange);
    assertThat(definition.getClustering()).isEqualTo(expectedClustering);

    LoadJobConfiguration loadConfig = captureLoadJobConfiguration(bigQuery);
    assertThat(loadConfig.getRangePartitioning()).isEqualTo(expectedRange);
    assertThat(loadConfig.getClustering()).isEqualTo(expectedClustering);
    assertThat(loadConfig.getTimePartitioning()).isNull();
  }

  @Test
  public void loadDataIntoTable_skipsTablePreCreationWhenTableExistsOrCreateNever()
      throws InterruptedException {
    Table existingRangeTable = mock(Table.class);
    when(existingRangeTable.getDefinition())
        .thenReturn(
            StandardTableDefinition.newBuilder()
                .setSchema(SCHEMA)
                .setRangePartitioning(
                    RangePartitioning.newBuilder()
                        .setField("range_key")
                        .setRange(range(0, 100, 10))
                        .build())
                .build());
    when(existingRangeTable.getRequirePartitionFilter()).thenReturn(null);

    BigQuery existingBq = mockLoadBigQuery();
    when(existingBq.getTable(TABLE_ID)).thenReturn(existingRangeTable);
    LoadDataOptions options = loadDataOptions("range_key", null, range(0, 100, 10), null, true);
    client(existingBq, Optional.empty(), Optional.empty(), 15)
        .loadDataIntoTable(
            options,
            ImmutableList.of("gs://bucket/data.parquet"),
            FormatOptions.parquet(),
            JobInfo.WriteDisposition.WRITE_TRUNCATE,
            Optional.of(SCHEMA),
            TABLE_ID,
            /* applyDestinationTableLayoutOptions= */ true);
    verify(existingBq, never()).create(any(TableInfo.class));
    assertThat(captureLoadJobConfiguration(existingBq).getRangePartitioning()).isNotNull();

    BigQuery createNeverBq = mockLoadBigQuery();
    when(createNeverBq.getTable(TABLE_ID)).thenReturn(null);
    when(options.getCreateDisposition())
        .thenReturn(Optional.of(JobInfo.CreateDisposition.CREATE_NEVER));
    client(createNeverBq, Optional.empty(), Optional.empty(), 15)
        .loadDataIntoTable(
            options,
            ImmutableList.of("gs://bucket/data.parquet"),
            FormatOptions.parquet(),
            JobInfo.WriteDisposition.WRITE_TRUNCATE,
            Optional.of(SCHEMA),
            TABLE_ID,
            /* applyDestinationTableLayoutOptions= */ true);
    verify(createNeverBq, never()).create(any(TableInfo.class));
    assertThat(captureLoadJobConfiguration(createNeverBq).getRangePartitioning()).isNotNull();

    BigQuery noSchemaBq = mockLoadBigQuery();
    when(noSchemaBq.getTable(TABLE_ID)).thenReturn(null);
    loadParquet(
        noSchemaBq,
        loadDataOptions("range_key", null, range(0, 100, 10), null, true),
        Optional.empty(),
        TABLE_ID,
        true);
    verify(noSchemaBq, never()).create(any(TableInfo.class));
    assertThat(captureLoadJobConfiguration(noSchemaBq).getRangePartitioning()).isNotNull();

    BigQuery filterFalseBq = mockLoadBigQuery();
    when(filterFalseBq.getTable(TABLE_ID)).thenReturn(null);
    loadParquet(
        filterFalseBq,
        loadDataOptions("range_key", null, range(0, 100, 10), null, false),
        Optional.of(SCHEMA),
        TABLE_ID,
        true);
    verify(filterFalseBq, never()).create(any(TableInfo.class));
    assertThat(captureLoadJobConfiguration(filterFalseBq).getRangePartitioning()).isNotNull();
  }

  @Test
  public void loadDataIntoTable_handlesPreCreationConflictAndPropagatesOtherErrors()
      throws InterruptedException {
    LoadDataOptions options = loadDataOptions("range_key", null, range(0, 100, 10), null, true);

    BigQuery conflictBq = mockLoadBigQuery();
    when(conflictBq.getTable(TABLE_ID)).thenReturn(null);
    when(conflictBq.create(any(TableInfo.class)))
        .thenThrow(new BigQueryException(409, "Already Exists"));
    loadParquet(conflictBq, options, Optional.of(SCHEMA), TABLE_ID, true);
    assertThat(captureLoadJobConfiguration(conflictBq).getRangePartitioning()).isNotNull();

    BigQuery forbiddenBq = mockLoadBigQuery();
    when(forbiddenBq.getTable(TABLE_ID)).thenReturn(null);
    when(forbiddenBq.create(any(TableInfo.class)))
        .thenThrow(new BigQueryException(403, "Access Denied"));
    BigQueryException exception =
        assertThrows(
            BigQueryException.class,
            () -> loadParquet(forbiddenBq, options, Optional.of(SCHEMA), TABLE_ID, true));
    assertThat(exception.getCode()).isEqualTo(403);
    verify(forbiddenBq, never()).create(any(JobInfo.class));
  }

  @Test
  public void loadDataIntoTable_configuresTimePartitioningAndRejectsUnfieldedRange()
      throws InterruptedException {
    BigQuery timeBq = mockLoadBigQuery();
    loadParquet(
        timeBq,
        loadDataOptions("event_ts", TimePartitioning.Type.HOUR, null, 86_400_000L, true),
        Optional.of(SCHEMA),
        TABLE_ID,
        true);
    verify(timeBq, never()).create(any(TableInfo.class));
    LoadJobConfiguration timeConfig = captureLoadJobConfiguration(timeBq);
    assertThat(timeConfig.getTimePartitioning())
        .isEqualTo(
            TimePartitioning.newBuilder(TimePartitioning.Type.HOUR)
                .setField("event_ts")
                .setExpirationMs(86_400_000L)
                .setRequirePartitionFilter(true)
                .build());
    assertThat(timeConfig.getRangePartitioning()).isNull();

    BigQuery missingFieldBq = mockLoadBigQuery();
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                loadParquet(
                    missingFieldBq,
                    loadDataOptions(null, null, range(0, 100, 10), null, null),
                    Optional.of(SCHEMA),
                    TABLE_ID,
                    true));
    assertThat(exception).hasMessageThat().contains("partitionField");
    verify(missingFieldBq, never()).create(any(JobInfo.class));
  }

  @Test
  public void loadDataIntoTable_omitsLayoutOptionsWhenDisabled() throws InterruptedException {
    BigQuery bigQuery = mockLoadBigQuery();
    when(bigQuery.getTable(TEMP_TABLE_ID)).thenReturn(null);
    BigQueryClient client = client(bigQuery, Optional.empty(), Optional.empty(), 15);
    LoadDataOptions options =
        loadDataOptions("range_key", null, range(0, 100, 10), null, true, "cluster_key");

    client.loadDataIntoTable(
        options,
        ImmutableList.of("gs://bucket/data.parquet"),
        FormatOptions.parquet(),
        JobInfo.WriteDisposition.WRITE_TRUNCATE,
        Optional.of(SCHEMA),
        TEMP_TABLE_ID,
        /* applyDestinationTableLayoutOptions= */ false);

    verify(bigQuery, never()).create(any(TableInfo.class));
    LoadJobConfiguration loadConfig = captureLoadJobConfiguration(bigQuery);
    assertThat(loadConfig.getTimePartitioning()).isNull();
    assertThat(loadConfig.getRangePartitioning()).isNull();
    assertThat(loadConfig.getClustering()).isNull();
  }

  @Test
  public void validateDestinationTableLayout_acceptsCompatibleOptions() {
    TableInfo dailyTimeTable =
        tableInfo(
            TimePartitioning.newBuilder(TimePartitioning.Type.DAY)
                .setField("event_ts")
                .setExpirationMs(86_400_000L)
                .setRequirePartitionFilter(false)
                .build(),
            null,
            ImmutableList.of("cluster_key", "range_key"));
    TableInfo rangeTable =
        tableInfo(
                null,
                RangePartitioning.newBuilder()
                    .setField("range_key")
                    .setRange(range(0, 100, 10))
                    .build(),
                ImmutableList.of("cluster_key"))
            .toBuilder()
            .setRequirePartitionFilter(true)
            .build();

    // Omitted options, default DAY partitionType, case-insensitive field names, and warn-only
    // partitionRequireFilter mismatch.
    BigQueryClient.validateDestinationTableLayout(dailyTimeTable, emptyOptions());
    BigQueryClient.validateDestinationTableLayout(
        dailyTimeTable, options("event_ts", null, null, 86_400_000L, null));
    BigQueryClient.validateDestinationTableLayout(
        dailyTimeTable,
        options(
            "EVENT_TS", TimePartitioning.Type.DAY, null, null, true, "CLUSTER_KEY", "RANGE_KEY"));

    // Matching range + clustering + requireFilter, warn-only requireFilter mismatch, and ignored
    // time options when range partitioning is configured.
    BigQueryClient.validateDestinationTableLayout(
        rangeTable, options("RANGE_KEY", null, range(0, 100, 10), null, true, "CLUSTER_KEY"));
    BigQueryClient.validateDestinationTableLayout(
        rangeTable, options("range_key", null, range(0, 100, 10), null, false));
    BigQueryClient.validateDestinationTableLayout(
        rangeTable,
        options("range_key", TimePartitioning.Type.DAY, range(0, 100, 10), 86_400_000L, null));
  }

  @Test
  public void validateDestinationTableLayout_rejectsIncompatibleOptions() {
    TableInfo timeDestination =
        tableInfo(
            TimePartitioning.newBuilder(TimePartitioning.Type.DAY)
                .setField("event_ts")
                .setExpirationMs(86_400_000L)
                .build(),
            null,
            ImmutableList.of("cluster_key", "range_key"));
    TableInfo rangeDestination =
        tableInfo(
            null,
            RangePartitioning.newBuilder()
                .setField("range_key")
                .setRange(range(0, 100, 10))
                .build(),
            ImmutableList.of());
    TableInfo ingestionTimeDestination =
        tableInfo(
            TimePartitioning.newBuilder(TimePartitioning.Type.DAY).build(),
            null,
            ImmutableList.of());

    assertLayoutMismatch(
        timeDestination,
        options("event_ts", TimePartitioning.Type.HOUR, null, null, null),
        "partitionType");
    assertLayoutMismatch(
        timeDestination,
        options(null, TimePartitioning.Type.DAY, null, null, null),
        "partitionField");
    assertLayoutMismatch(
        timeDestination, options(null, null, null, 172_800_000L, null), "partitionExpirationMs");
    assertLayoutMismatch(
        timeDestination,
        options(null, null, null, null, null, "range_key", "cluster_key"),
        "clusteredFields");
    assertLayoutMismatch(
        rangeDestination,
        options("range_key", null, range(0, 100, 20), null, null),
        "partitionRange");
    assertLayoutMismatch(
        timeDestination, options("range_key", null, range(0, 100, 10), null, null), "partitioning");
    assertLayoutMismatch(
        ingestionTimeDestination,
        emptyOptions(),
        "does not support ingestion-time partitioned destination table");
  }

  @Test
  public void dynamicOverwrite_failsClosedWithoutSubmittingJobForInvalidDestination() {
    BigQuery bigQuery = mockBigQuery("project", Optional.empty());
    BigQueryClient client = client(bigQuery, Optional.empty(), Optional.empty(), 15);

    when(bigQuery.getTable(TABLE_ID)).thenReturn(null);
    IllegalArgumentException missingException =
        assertThrows(
            IllegalArgumentException.class,
            () -> client.createTempTableAfterValidatingDestination(SCHEMA, emptyOptions()));
    assertThat(missingException).hasMessageThat().contains("no longer exists");
    IllegalArgumentException directMissingException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                client.overwriteDestinationWithTemporaryDynamicPartitons(TEMP_TABLE_ID, TABLE_ID));
    assertThat(directMissingException).hasMessageThat().contains("no longer exists");

    Table ingestionTimeTable =
        mockTableWithDefinition(
            StandardTableDefinition.newBuilder()
                .setSchema(SCHEMA)
                .setTimePartitioning(TimePartitioning.newBuilder(TimePartitioning.Type.DAY).build())
                .build());
    when(bigQuery.getTable(TABLE_ID)).thenReturn(ingestionTimeTable);
    IllegalArgumentException directIngestionException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                client.overwriteDestinationWithTemporaryDynamicPartitons(TEMP_TABLE_ID, TABLE_ID));
    assertThat(directIngestionException)
        .hasMessageThat()
        .contains("does not support ingestion-time partitioned destination table");

    Table unpartitionedTable = mockTableWithDefinition(StandardTableDefinition.of(SCHEMA));
    when(bigQuery.getTable(TABLE_ID)).thenReturn(unpartitionedTable);
    IllegalArgumentException unpartitionedException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                client.overwriteDestinationWithTemporaryDynamicPartitons(
                    TEMP_TABLE_ID, emptyOptions()));
    assertThat(unpartitionedException).hasMessageThat().contains("is unpartitioned");

    Table dailyTable =
        mockTableWithDefinition(
            StandardTableDefinition.newBuilder()
                .setSchema(SCHEMA)
                .setTimePartitioning(
                    TimePartitioning.newBuilder(TimePartitioning.Type.DAY)
                        .setField("event_ts")
                        .build())
                .build());
    when(bigQuery.getTable(TABLE_ID)).thenReturn(dailyTable);
    IllegalArgumentException mismatchException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                client.overwriteDestinationWithTemporaryDynamicPartitons(
                    TEMP_TABLE_ID,
                    options("event_ts", TimePartitioning.Type.HOUR, null, null, null)));
    assertThat(mismatchException).hasMessageThat().contains("partitionType");

    verify(bigQuery, never()).create(any(TableInfo.class));
    verify(bigQuery, never()).create(any(JobInfo.class));
  }

  @Test
  public void dynamicOverwrite_directWriteFallsBackForUnpartitionedDestination() {
    BigQuery bigQuery = mockBigQuery("project", Optional.empty());
    Table unpartitionedTable = mockTableWithDefinition(StandardTableDefinition.of(SCHEMA));
    when(bigQuery.getTable(TABLE_ID)).thenReturn(unpartitionedTable);
    BigQueryClient client = client(bigQuery, Optional.empty(), Optional.empty(), 15);

    client.overwriteDestinationWithTemporaryDynamicPartitons(TEMP_TABLE_ID, TABLE_ID);

    assertThat(queryJobs).hasSize(1);
    assertThat(queryJobs.get(0).getQuery()).contains("WHEN NOT MATCHED BY SOURCE THEN DELETE");
  }

  private void loadParquet(
      BigQuery bigQuery,
      LoadDataOptions options,
      Optional<Schema> schema,
      TableId destinationTableId,
      boolean applyDestinationTableLayoutOptions) {
    client(bigQuery, Optional.empty(), Optional.empty(), 15)
        .loadDataIntoTable(
            options,
            ImmutableList.of("gs://bucket/data.parquet"),
            FormatOptions.parquet(),
            JobInfo.WriteDisposition.WRITE_TRUNCATE,
            schema,
            destinationTableId,
            applyDestinationTableLayoutOptions);
  }

  private BigQuery mockLoadBigQuery() throws InterruptedException {
    BigQuery bigQuery = mockBigQuery("project", Optional.empty());
    Job finishedJob = mock(Job.class);
    when(finishedJob.getStatus()).thenReturn(mock(JobStatus.class));
    Job createdJob = mock(Job.class);
    when(createdJob.waitFor(any())).thenReturn(finishedJob);
    when(bigQuery.create(any(JobInfo.class))).thenReturn(createdJob);
    return bigQuery;
  }

  private static LoadJobConfiguration captureLoadJobConfiguration(BigQuery bigQuery) {
    ArgumentCaptor<JobInfo> jobInfoCaptor = ArgumentCaptor.forClass(JobInfo.class);
    verify(bigQuery).create(jobInfoCaptor.capture());
    return jobInfoCaptor.getValue().getConfiguration();
  }

  private static Table mockTableWithDefinition(StandardTableDefinition definition) {
    Table table = mock(Table.class);
    when(table.getTableId()).thenReturn(TABLE_ID);
    when(table.getDefinition()).thenReturn(definition);
    return table;
  }

  private static TableInfo tableInfo(
      TimePartitioning timePartitioning,
      RangePartitioning rangePartitioning,
      ImmutableList<String> clusteredFields) {
    StandardTableDefinition.Builder definition =
        StandardTableDefinition.newBuilder().setSchema(SCHEMA);
    if (timePartitioning != null) {
      definition.setTimePartitioning(timePartitioning);
    }
    if (rangePartitioning != null) {
      definition.setRangePartitioning(rangePartitioning);
    }
    if (!clusteredFields.isEmpty()) {
      definition.setClustering(Clustering.newBuilder().setFields(clusteredFields).build());
    }
    return TableInfo.of(TABLE_ID, definition.build());
  }

  private static RangePartitioning.Range range(long start, long end, long interval) {
    return RangePartitioning.Range.newBuilder()
        .setStart(start)
        .setEnd(end)
        .setInterval(interval)
        .build();
  }

  private static DestinationValidationOptions emptyOptions() {
    return options(null, null, null, null, null);
  }

  private static DestinationValidationOptions options(
      String partitionField,
      TimePartitioning.Type partitionType,
      RangePartitioning.Range partitionRange,
      Long partitionExpirationMs,
      Boolean partitionRequireFilter,
      String... clusteredFields) {
    return loadDataOptions(
        partitionField,
        partitionType,
        partitionRange,
        partitionExpirationMs,
        partitionRequireFilter,
        clusteredFields);
  }

  private static TestOptions loadDataOptions(
      String partitionField,
      TimePartitioning.Type partitionType,
      RangePartitioning.Range partitionRange,
      Long partitionExpirationMs,
      Boolean partitionRequireFilter,
      String... clusteredFields) {
    TestOptions options = mock(TestOptions.class);
    when(options.getTableId()).thenReturn(TABLE_ID);
    when(options.getPartitionField()).thenReturn(Optional.ofNullable(partitionField));
    when(options.getPartitionType()).thenReturn(Optional.ofNullable(partitionType));
    when(options.getPartitionTypeOrDefault())
        .thenReturn(partitionType == null ? TimePartitioning.Type.DAY : partitionType);
    when(options.getPartitionRange()).thenReturn(Optional.ofNullable(partitionRange));
    when(options.getPartitionExpirationMs())
        .thenReturn(
            partitionExpirationMs == null
                ? OptionalLong.empty()
                : OptionalLong.of(partitionExpirationMs));
    when(options.getPartitionRequireFilter())
        .thenReturn(Optional.ofNullable(partitionRequireFilter));
    when(options.getClusteredFields())
        .thenReturn(
            clusteredFields.length == 0
                ? Optional.empty()
                : Optional.of(ImmutableList.copyOf(clusteredFields)));
    return options;
  }

  private interface TestOptions extends LoadDataOptions, DestinationValidationOptions {}

  private static void assertLayoutMismatch(
      TableInfo destination, DestinationValidationOptions options, String expectedMessage) {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> BigQueryClient.validateDestinationTableLayout(destination, options));
    assertThat(exception).hasMessageThat().contains(expectedMessage);
  }
}
