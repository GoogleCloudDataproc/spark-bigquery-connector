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
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.LoadJobConfiguration;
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
  public void testLoadDataIntoTableWithReservation() throws Exception {
    String reservation = "projects/admin-project/locations/europe-west3/reservations/load";
    BigQueryClient.LoadDataOptions options =
        mock(BigQueryClient.LoadDataOptions.class, CALLS_REAL_METHODS);
    when(options.getLoadJobReservation()).thenReturn(Optional.of(reservation));

    LoadJobConfiguration configuration = submitLoadJob(options, TABLE.getTableId());

    assertThat(configuration.getReservation()).isEqualTo(reservation);
    assertThat(configuration.getDestinationTable()).isEqualTo(TABLE.getTableId());
  }

  @Test
  public void testLoadDataIntoTableWithoutReservation() throws Exception {
    BigQueryClient.LoadDataOptions options =
        mock(BigQueryClient.LoadDataOptions.class, CALLS_REAL_METHODS);

    LoadJobConfiguration configuration = submitLoadJob(options, TABLE.getTableId());

    assertThat(configuration.getReservation()).isNull();
  }

  @Test
  public void testLoadDataIntoTemporaryTableWithReservationAndSchemaUpdates() throws Exception {
    String reservation = "projects/admin-project/locations/europe-west3/reservations/load";
    TableId temporaryTable = TableId.of("p", "d", "temporary_table");
    BigQueryClient.LoadDataOptions options =
        mock(BigQueryClient.LoadDataOptions.class, CALLS_REAL_METHODS);
    when(options.getLoadJobReservation()).thenReturn(Optional.of(reservation));
    when(options.getLoadSchemaUpdateOptions())
        .thenReturn(
            ImmutableList.of(
                JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
                JobInfo.SchemaUpdateOption.ALLOW_FIELD_RELAXATION));

    LoadJobConfiguration configuration = submitLoadJob(options, temporaryTable);

    assertThat(configuration.getReservation()).isEqualTo(reservation);
    assertThat(configuration.getDestinationTable()).isEqualTo(temporaryTable);
    assertThat(configuration.getSchemaUpdateOptions())
        .containsExactly(
            JobInfo.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
            JobInfo.SchemaUpdateOption.ALLOW_FIELD_RELAXATION);
  }

  private LoadJobConfiguration submitLoadJob(
      BigQueryClient.LoadDataOptions options, TableId destinationTable) throws Exception {
    BigQuery bigQuery = mock(BigQuery.class);
    when(bigQuery.getOptions())
        .thenReturn(
            BigQueryOptions.newBuilder()
                .setProjectId("p")
                .setCredentials(NoCredentials.getInstance())
                .build());
    Job job = mock(Job.class);
    when(bigQuery.create(any(JobInfo.class))).thenReturn(job);
    when(job.waitFor()).thenReturn(job);
    when(job.getStatus()).thenReturn(mock(JobStatus.class));
    when(options.getTableId()).thenReturn(TABLE.getTableId());
    BigQueryClient client =
        new BigQueryClient(
            bigQuery,
            Optional.empty(),
            Optional.empty(),
            CacheBuilder.newBuilder().build(),
            ImmutableMap.of(),
            Priority.INTERACTIVE,
            Optional.empty(),
            360);

    client.loadDataIntoTable(
        options,
        ImmutableList.of("gs://bucket/data.avro"),
        FormatOptions.avro(),
        JobInfo.WriteDisposition.WRITE_APPEND,
        Optional.of(Schema.of()),
        destinationTable);

    ArgumentCaptor<JobInfo> jobInfo = ArgumentCaptor.forClass(JobInfo.class);
    verify(bigQuery).create(jobInfo.capture());
    return jobInfo.getValue().getConfiguration();
  }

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

  @Test
  public void testTableSizeSqlWithSnapshotTimeIgnoresViews() {
    TableInfo view = TableInfo.of(TableId.of("p", "d", "v"), ViewDefinition.of("SELECT 1"));
    assertThat(
            BigQueryClient.createTableSizeSql(view, Optional.of("x > 1"), OptionalLong.of(1234L)))
        .doesNotContain("FOR SYSTEM_TIME");
  }
}
