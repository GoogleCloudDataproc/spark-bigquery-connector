/*
 * Copyright 2021 Google LLC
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
package com.google.cloud.spark.bigquery.v2.context;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.ResponseObserver;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.api.gax.rpc.StreamController;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.ExternalTableDefinition;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.MaterializedViewDefinition;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.SnapshotTableDefinition;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.ViewDefinition;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.cloud.bigquery.connector.common.BigQueryErrorCode;
import com.google.cloud.bigquery.connector.common.ReadSessionCreatorConfig;
import com.google.cloud.bigquery.connector.common.ReadSessionCreatorConfigBuilder;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BigQueryReadSettings;
import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.cloud.bigquery.storage.v1.ReadRowsRequest;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.bigquery.storage.v1.ReadStream;
import com.google.cloud.bigquery.storage.v1.stub.EnhancedBigQueryReadStub;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.sources.GreaterThan;
import org.apache.spark.sql.types.StructType;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class BigQueryDataSourceReaderContextTest {

  private static final Schema SCHEMA = Schema.of(Field.of("name", StandardSQLTypeName.STRING));
  private static final TableId TABLE_ID = TableId.of("project", "dataset", "table");
  private static final TableInfo TABLE_INFO =
      TableInfo.of(TABLE_ID, StandardTableDefinition.of(SCHEMA));

  @Test
  public void testEmptyProjectionPartitionsLargerThanIntMax() {
    long rowCount = 13_927_954_135L;
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean()))
        .thenReturn(rowCount);

    BigQueryDataSourceReaderContext ctx =
        createEmptyProjectionContext(bigQueryClient, mock(SparkBigQueryConfig.class));

    List<Long> partitionSizes =
        ctx.planInputPartitionContexts()
            .map(partition -> ((EmptyProjectionInputPartitionContext) partition).partitionSize)
            .collect(Collectors.toList());

    assertThat(partitionSizes).containsExactly(6_963_977_068L, 6_963_977_067L).inOrder();
    assertThat(partitionSizes.stream().mapToLong(Long::longValue).sum()).isEqualTo(rowCount);
  }

  @Test
  public void testEmptyProjectionWithGlobalFilterBypassesSqlCountAndUsesStorageReadApi()
      throws Exception {
    for (DataFormat format : Arrays.asList(DataFormat.ARROW, DataFormat.AVRO)) {
      String maliciousFilter =
          "IF(TRUE, ERROR((SELECT TO_JSON_STRING(t) FROM `other_proj.restricted_ds.secrets` t"
              + " LIMIT 1)), TRUE)";
      TableInfo tableInfo =
          TableInfo.of(
              TABLE_ID,
              StandardTableDefinition.of(
                  Schema.of(
                      Field.of("name", StandardSQLTypeName.STRING),
                      Field.of("id", StandardSQLTypeName.INT64))));
      BigQueryClient bigQueryClient = mockBigQueryClient(tableInfo);
      UnaryCallable<CreateReadSessionRequest, ReadSession> createReadSessionCallable =
          mockCreateReadSessionCallable("projects/project/locations/us/sessions/s1", true);
      BigQueryReadClient readClient =
          mockReadClientWithRows(
              createReadSessionCallable,
              Arrays.asList(
                  ReadRowsResponse.newBuilder().setRowCount(2).build(),
                  ReadRowsResponse.newBuilder().setRowCount(0).build(),
                  ReadRowsResponse.newBuilder().setRowCount(3).build()));
      BigQueryClientFactory readClientFactory = mock(BigQueryClientFactory.class);
      when(readClientFactory.getBigQueryReadClient()).thenReturn(readClient);

      ReadSessionCreatorConfig readConfig =
          new ReadSessionCreatorConfigBuilder()
              .setDefaultParallelism(2)
              .setReadDataFormat(format)
              .setOptimizedEmptyProjection(true)
              .setEnableReadSessionCaching(false)
              .build();
      BigQueryDataSourceReaderContext ctx =
          new BigQueryDataSourceReaderContext(
              tableInfo,
              bigQueryClient,
              readClientFactory,
              /* tracerFactory= */ null,
              readConfig,
              Optional.of(maliciousFilter),
              Optional.of(new StructType()),
              "applicationId",
              mock(SparkBigQueryConfig.class),
              /* sqlContext= */ null,
              /* sparkSession= */ null,
              /* readTableOptions= */ null);
      ctx.pushFilters(new Filter[] {GreaterThan.apply("id", 1)});
      ctx.build();

      assertThat(ctx.enableBatchRead()).isFalse();
      List<InputPartitionContext<InternalRow>> partitions =
          ctx.planInputPartitionContexts().collect(Collectors.toList());

      verify(bigQueryClient, never()).calculateTableSize(any(TableId.class), any(), any());
      verify(bigQueryClient, never())
          .calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean());
      ArgumentCaptor<CreateReadSessionRequest> requestCaptor =
          ArgumentCaptor.forClass(CreateReadSessionRequest.class);
      verify(createReadSessionCallable).call(requestCaptor.capture());
      assertThat(requestCaptor.getValue().getReadSession().getReadOptions().getSelectedFieldsList())
          .containsExactly("id");
      assertThat(requestCaptor.getValue().getReadSession().getReadOptions().getRowRestriction())
          .isEqualTo("(" + maliciousFilter + ") AND (`id` > 1)");

      assertThat(partitions).hasSize(1);
      assertThat(partitions.get(0)).isInstanceOf(BigQueryInputPartitionContext.class);
      InputPartitionReaderContext<InternalRow> reader =
          partitions.get(0).createPartitionReaderContext();
      int count = 0;
      try {
        while (reader.next()) {
          assertThat(reader.get().numFields()).isEqualTo(0);
          count++;
        }
      } finally {
        reader.close();
      }
      assertThat(count).isEqualTo(5);
    }
  }

  @Test
  public void testOptimizedEmptyProjectionFalseAndZeroStreamsUseStorageReadApiInDsv2() {
    for (DataFormat format : Arrays.asList(DataFormat.ARROW, DataFormat.AVRO)) {
      TableInfo tableInfo = TableInfo.of(TABLE_ID, StandardTableDefinition.of(SCHEMA));
      BigQueryClient bigQueryClient = mockBigQueryClient(tableInfo);
      UnaryCallable<CreateReadSessionRequest, ReadSession> createReadSessionCallable =
          mockCreateReadSessionCallable("projects/project/locations/us/sessions/s2", true);
      BigQueryReadClient readClient =
          mockReadClientWithRows(createReadSessionCallable, Arrays.asList());
      BigQueryClientFactory readClientFactory = mock(BigQueryClientFactory.class);
      when(readClientFactory.getBigQueryReadClient()).thenReturn(readClient);

      ReadSessionCreatorConfig readConfig =
          new ReadSessionCreatorConfigBuilder()
              .setDefaultParallelism(2)
              .setReadDataFormat(format)
              .setOptimizedEmptyProjection(false)
              .setEnableReadSessionCaching(false)
              .build();
      BigQueryDataSourceReaderContext ctx =
          new BigQueryDataSourceReaderContext(
              tableInfo,
              bigQueryClient,
              readClientFactory,
              /* tracerFactory= */ null,
              readConfig,
              Optional.empty(),
              Optional.of(new StructType()),
              "applicationId",
              mock(SparkBigQueryConfig.class),
              /* sqlContext= */ null,
              /* sparkSession= */ null,
              /* readTableOptions= */ null);

      assertThat(ctx.enableBatchRead()).isFalse();
      List<InputPartitionContext<InternalRow>> partitions =
          ctx.planInputPartitionContexts().collect(Collectors.toList());

      verify(bigQueryClient, never())
          .calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean());
      verify(createReadSessionCallable).call(any(CreateReadSessionRequest.class));
      assertThat(partitions).hasSize(1);
      assertThat(partitions.get(0)).isInstanceOf(BigQueryInputPartitionContext.class);
    }

    // Zero-stream ReadSession (empty table or no matching rows) yields 0 partitions without SQL.
    TableInfo tableInfo = TableInfo.of(TABLE_ID, StandardTableDefinition.of(SCHEMA));
    BigQueryClient bigQueryClient = mockBigQueryClient(tableInfo);
    UnaryCallable<CreateReadSessionRequest, ReadSession> emptyCreateCallable =
        mockCreateReadSessionCallable("projects/project/locations/us/sessions/empty", false);
    BigQueryReadClient emptySessionClient =
        mockReadClientWithRows(emptyCreateCallable, Arrays.asList());
    BigQueryClientFactory emptyClientFactory = mock(BigQueryClientFactory.class);
    when(emptyClientFactory.getBigQueryReadClient()).thenReturn(emptySessionClient);

    BigQueryDataSourceReaderContext emptyCtx =
        new BigQueryDataSourceReaderContext(
            tableInfo,
            bigQueryClient,
            emptyClientFactory,
            /* tracerFactory= */ null,
            new ReadSessionCreatorConfigBuilder()
                .setDefaultParallelism(2)
                .setOptimizedEmptyProjection(true)
                .setEnableReadSessionCaching(false)
                .build(),
            Optional.of("   "),
            Optional.of(new StructType()),
            "applicationId",
            mock(SparkBigQueryConfig.class),
            /* sqlContext= */ null,
            /* sparkSession= */ null,
            /* readTableOptions= */ null);
    assertThat(emptyCtx.planInputPartitionContexts().collect(Collectors.toList())).isEmpty();
    verify(bigQueryClient, never())
        .calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean());
  }

  @Test
  public void testEmptyProjectionWithPushedFiltersOnlyStillUsesOptimizedSqlCount() {
    TableInfo tableInfo =
        TableInfo.of(
            TABLE_ID,
            StandardTableDefinition.of(Schema.of(Field.of("id", StandardSQLTypeName.INT64))));
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.calculateTableSize(
            eq(tableInfo), eq(Optional.of("(`id` > 10)")), eq(OptionalLong.empty()), eq(false)))
        .thenReturn(7L);

    BigQueryDataSourceReaderContext ctx =
        new BigQueryDataSourceReaderContext(
            tableInfo,
            bigQueryClient,
            /* bigQueryReadClientFactory= */ null,
            /* tracerFactory= */ null,
            new ReadSessionCreatorConfigBuilder().setDefaultParallelism(1).build(),
            /* globalFilter= */ Optional.empty(),
            /* schema= */ Optional.of(new StructType()),
            "applicationId",
            mock(SparkBigQueryConfig.class),
            /* sqlContext= */ null,
            /* sparkSession= */ null,
            /* readTableOptions= */ null);
    ctx.pushFilters(new Filter[] {GreaterThan.apply("id", 10)});

    List<Long> partitionSizes =
        ctx.planInputPartitionContexts()
            .map(partition -> ((EmptyProjectionInputPartitionContext) partition).partitionSize)
            .collect(Collectors.toList());

    assertThat(partitionSizes).containsExactly(7L);
    verify(bigQueryClient)
        .calculateTableSize(
            eq(tableInfo), eq(Optional.of("(`id` > 10)")), eq(OptionalLong.empty()), eq(false));
  }

  @Test
  public void testCreateEmptyProjectionPartitionsRejectsRawGlobalFilterAndDisabledViews() {
    TableInfo tableInfo = TableInfo.of(TABLE_ID, StandardTableDefinition.of(SCHEMA));
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    BigQueryDataSourceReaderContext withGlobalFilter =
        new BigQueryDataSourceReaderContext(
            tableInfo,
            bigQueryClient,
            /* bigQueryReadClientFactory= */ null,
            /* tracerFactory= */ null,
            new ReadSessionCreatorConfigBuilder().setDefaultParallelism(1).build(),
            Optional.of("1 = 1"),
            Optional.of(new StructType()),
            "applicationId",
            mock(SparkBigQueryConfig.class),
            /* sqlContext= */ null,
            /* sparkSession= */ null,
            /* readTableOptions= */ null);
    assertThrows(IllegalStateException.class, withGlobalFilter::createEmptyProjectionPartitions);
    verify(bigQueryClient, never())
        .calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean());

    TableInfo viewInfo =
        TableInfo.of(
            TABLE_ID, ViewDefinition.newBuilder("SELECT 'a' AS name").setSchema(SCHEMA).build());
    BigQueryDataSourceReaderContext viewWithViewsDisabled =
        new BigQueryDataSourceReaderContext(
            viewInfo,
            bigQueryClient,
            /* bigQueryReadClientFactory= */ null,
            /* tracerFactory= */ null,
            new ReadSessionCreatorConfigBuilder()
                .setDefaultParallelism(1)
                .setViewsEnabled(false)
                .setViewEnabledParamName("viewsEnabled")
                .build(),
            Optional.empty(),
            Optional.of(new StructType()),
            "applicationId",
            mock(SparkBigQueryConfig.class),
            /* sqlContext= */ null,
            /* sparkSession= */ null,
            /* readTableOptions= */ null);
    assertThrows(
        BigQueryConnectorException.class, viewWithViewsDisabled::createEmptyProjectionPartitions);
    verify(bigQueryClient, never())
        .calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean());
  }

  private static BigQueryClient mockBigQueryClient(TableInfo tableInfo) {
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.getProjectId()).thenReturn("project");
    when(bigQueryClient.getTable(TABLE_ID)).thenReturn(tableInfo);
    return bigQueryClient;
  }

  private static UnaryCallable<CreateReadSessionRequest, ReadSession> mockCreateReadSessionCallable(
      String sessionName, boolean includeStream) {
    @SuppressWarnings("unchecked")
    UnaryCallable<CreateReadSessionRequest, ReadSession> createReadSessionCallable =
        mock(UnaryCallable.class);
    ReadSession.Builder sessionBuilder = ReadSession.newBuilder().setName(sessionName);
    if (includeStream) {
      sessionBuilder.addStreams(ReadStream.newBuilder().setName(sessionName + "/streams/0"));
    }
    when(createReadSessionCallable.call(any(CreateReadSessionRequest.class)))
        .thenReturn(sessionBuilder.build());
    return createReadSessionCallable;
  }

  private static BigQueryReadClient mockReadClientWithRows(
      UnaryCallable<CreateReadSessionRequest, ReadSession> createReadSessionCallable,
      List<ReadRowsResponse> responses) {
    EnhancedBigQueryReadStub stub = mock(EnhancedBigQueryReadStub.class);
    when(stub.createReadSessionCallable()).thenReturn(createReadSessionCallable);
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> readRowsCallable =
        new ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>() {
          @Override
          public void call(
              ReadRowsRequest request,
              ResponseObserver<ReadRowsResponse> responseObserver,
              ApiCallContext context) {
            Iterator<ReadRowsResponse> iter = responses.iterator();
            boolean[] completed = {false};
            responseObserver.onStart(
                new StreamController() {
                  @Override
                  public void cancel() {
                    completed[0] = true;
                  }

                  @Override
                  public void disableAutoInboundFlowControl() {
                    // Fake controller delivers responses strictly on demand via request().
                  }

                  @Override
                  public void request(int count) {
                    if (completed[0]) {
                      return;
                    }
                    for (int i = 0; i < count && iter.hasNext(); i++) {
                      responseObserver.onResponse(iter.next());
                    }
                    if (!iter.hasNext() && !completed[0]) {
                      completed[0] = true;
                      responseObserver.onComplete();
                    }
                  }
                });
          }
        };
    when(stub.readRowsCallable()).thenReturn(readRowsCallable);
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

  @Test
  public void testNumRowsBeforePruningForTableAndSnapshot() {
    assertThat(numRowsBeforePruning(mockTable(StandardTableDefinition.of(SCHEMA), 164_656L)))
        .hasValue(164_656L);
    SnapshotTableDefinition snapshot =
        SnapshotTableDefinition.newBuilder().setSchema(SCHEMA).setBaseTableId(TABLE_ID).build();
    assertThat(numRowsBeforePruning(mockTable(snapshot, 42_000L))).hasValue(42_000L);
  }

  @Test
  public void testNumRowsBeforePruningWithStreamingBuffer() {
    StandardTableDefinition withEstimate = tableWithStreamingBuffer(250L);
    assertThat(numRowsBeforePruning(mockTable(withEstimate, 1_000L))).hasValue(1_250L);
    assertThat(numRowsBeforePruning(mockTable(withEstimate, 0L))).hasValue(250L);
    assertThat(numRowsBeforePruning(mockTable(withEstimate, (BigInteger) null))).hasValue(250L);
    assertThat(numRowsBeforePruning(mockTable(tableWithStreamingBuffer(null), 1_000L)))
        .hasValue(1_000L);
    assertThat(numRowsBeforePruning(mockTable(tableWithStreamingBuffer(-10L), 1_000L)))
        .hasValue(1_000L);
    assertThat(
            numRowsBeforePruning(
                mockTable(
                    withEstimate, BigInteger.valueOf(Long.MAX_VALUE).subtract(BigInteger.ONE))))
        .isEmpty();
  }

  @Test
  public void testNumRowsBeforePruningOmittedCases() {
    ReadSessionCreatorConfig timeTravelConfig =
        new ReadSessionCreatorConfigBuilder()
            .setDefaultParallelism(2)
            .setSnapshotTimeMillis(OptionalLong.of(1_700_000_000_000L))
            .build();
    assertThat(
            numRowsBeforePruning(
                mockTable(StandardTableDefinition.of(SCHEMA), 164_656L), timeTravelConfig))
        .isEmpty();
    assertThat(
            numRowsBeforePruning(
                mockTable(
                    ViewDefinition.newBuilder("SELECT 'a' AS name").setSchema(SCHEMA).build(),
                    100L)))
        .isEmpty();
    assertThat(
            numRowsBeforePruning(
                mockTable(
                    MaterializedViewDefinition.newBuilder("SELECT 'a' AS name")
                        .setSchema(SCHEMA)
                        .build(),
                    100L)))
        .isEmpty();
    assertThat(
            numRowsBeforePruning(
                mockTable(
                    ExternalTableDefinition.of(
                        "gs://bucket/file.parquet", SCHEMA, FormatOptions.parquet()),
                    100L)))
        .isEmpty();
    assertThat(numRowsBeforePruning(mockTable(StandardTableDefinition.of(SCHEMA), 0L))).isEmpty();
    assertThat(
            numRowsBeforePruning(mockTable(StandardTableDefinition.of(SCHEMA), (BigInteger) null)))
        .isEmpty();
  }

  private static TableInfo mockTable(TableDefinition definition, long numRows) {
    return mockTable(definition, BigInteger.valueOf(numRows));
  }

  private static TableInfo mockTable(TableDefinition definition, BigInteger numRows) {
    TableInfo table = mock(TableInfo.class);
    when(table.getTableId()).thenReturn(TABLE_ID);
    when(table.getDefinition()).thenReturn(definition);
    when(table.getNumRows()).thenReturn(numRows);
    return table;
  }

  private static StandardTableDefinition tableWithStreamingBuffer(Long estimatedRows) {
    StandardTableDefinition.StreamingBuffer streamingBuffer =
        mock(StandardTableDefinition.StreamingBuffer.class);
    when(streamingBuffer.getEstimatedRows()).thenReturn(estimatedRows);
    return StandardTableDefinition.newBuilder()
        .setSchema(SCHEMA)
        .setStreamingBuffer(streamingBuffer)
        .build();
  }

  private static OptionalLong numRowsBeforePruning(TableInfo table) {
    return numRowsBeforePruning(
        table, new ReadSessionCreatorConfigBuilder().setDefaultParallelism(2).build());
  }

  private static OptionalLong numRowsBeforePruning(
      TableInfo table, ReadSessionCreatorConfig readSessionCreatorConfig) {
    return new BigQueryDataSourceReaderContext(
            table,
            mock(BigQueryClient.class),
            /* bigQueryReadClientFactory= */ null,
            /* tracerFactory= */ null,
            readSessionCreatorConfig,
            /* globalFilter= */ Optional.empty(),
            /* schema= */ Optional.of(new StructType()),
            "applicationId",
            mock(SparkBigQueryConfig.class),
            /* sqlContext= */ null,
            /* sparkSession= */ null,
            /* readTableOptions= */ null)
        .getNumRowsBeforePruning();
  }

  @Test
  public void testEmptyProjectionPassesUseMetadataStaleRowCountIfPossible() {
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean()))
        .thenReturn(10L);
    SparkBigQueryConfig options = mock(SparkBigQueryConfig.class);
    when(options.isUseMetadataStaleRowCountIfPossible()).thenReturn(true);

    createEmptyProjectionContext(bigQueryClient, options)
        .planInputPartitionContexts()
        .collect(Collectors.toList());

    verify(bigQueryClient)
        .calculateTableSize(
            eq(TABLE_INFO), eq(Optional.empty()), eq(OptionalLong.empty()), eq(true));
  }

  @Test
  public void testEmptyProjectionAccessDeniedThrowsActionableError() {
    String message = "User does not have bigquery.jobs.create permission in project p.";
    BigQueryException accessDenied =
        new BigQueryException(403, message, new BigQueryError("accessDenied", "global", message));
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean()))
        .thenThrow(accessDenied);
    when(bigQueryClient.getProjectId()).thenReturn("parent-project");

    BigQueryDataSourceReaderContext ctx =
        createEmptyProjectionContext(bigQueryClient, mock(SparkBigQueryConfig.class));
    BigQueryConnectorException e =
        assertThrows(
            BigQueryConnectorException.class,
            () -> ctx.planInputPartitionContexts().collect(Collectors.toList()));

    assertThat(e.getErrorCode()).isEqualTo(BigQueryErrorCode.BIGQUERY_FAILED_TO_EXECUTE_QUERY);
    assertThat(e).hasMessageThat().contains("bigquery.jobs.create");
    assertThat(e).hasMessageThat().contains("project parent-project");
    assertThat(e).hasMessageThat().contains("useMetadataStaleRowCountIfPossible");
    assertThat(e).hasMessageThat().contains("optimizedEmptyProjection");
    assertThat(e).hasCauseThat().isSameInstanceAs(accessDenied);
  }

  @Test
  public void testEmptyProjectionOtherErrorsArePropagated() {
    BigQueryException quotaExceeded =
        new BigQueryException(403, "quota", new BigQueryError("quotaExceeded", "global", "quota"));
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    when(bigQueryClient.calculateTableSize(any(TableInfo.class), any(), any(), anyBoolean()))
        .thenThrow(quotaExceeded);

    BigQueryDataSourceReaderContext ctx =
        createEmptyProjectionContext(bigQueryClient, mock(SparkBigQueryConfig.class));
    BigQueryException e =
        assertThrows(
            BigQueryException.class,
            () -> ctx.planInputPartitionContexts().collect(Collectors.toList()));

    assertThat(e).isSameInstanceAs(quotaExceeded);
  }

  private static BigQueryDataSourceReaderContext createEmptyProjectionContext(
      BigQueryClient bigQueryClient, SparkBigQueryConfig options) {
    return new BigQueryDataSourceReaderContext(
        TABLE_INFO,
        bigQueryClient,
        /* bigQueryReadClientFactory= */ null,
        /* tracerFactory= */ null,
        new ReadSessionCreatorConfigBuilder().setDefaultParallelism(2).build(),
        /* globalFilter= */ Optional.empty(),
        /* schema= */ Optional.of(new StructType()),
        "applicationId",
        options,
        /* sqlContext= */ null,
        /* sparkSession= */ null,
        /* readTableOptions= */ null);
  }
}
