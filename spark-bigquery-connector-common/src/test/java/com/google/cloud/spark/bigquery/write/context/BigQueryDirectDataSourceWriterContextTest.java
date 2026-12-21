/*
 * Copyright 2022 Google LLC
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
package com.google.cloud.spark.bigquery.write.context;

import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.*;

import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.cloud.bigquery.connector.common.JobOperation;
import com.google.cloud.bigquery.storage.v1.BatchCommitWriteStreamsRequest;
import com.google.cloud.bigquery.storage.v1.BatchCommitWriteStreamsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.stub.BigQueryWriteStub;
import com.google.cloud.spark.bigquery.PartitionOverwriteMode;
import com.google.cloud.spark.bigquery.SchemaConvertersConfiguration;
import com.google.common.base.Optional;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.Timestamp;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class BigQueryDirectDataSourceWriterContextTest {

  @Mock BigQueryClient bigQueryClient;

  @Mock BigQueryClientFactory bigQueryClientFactory;

  @Mock UnaryCallable<BatchCommitWriteStreamsRequest, BatchCommitWriteStreamsResponse> batchCommit;

  @Mock RetrySettings bigqueryDataWriterHelperRetrySettings;

  TableId destinationTableId = TableId.of("dataset", "table");
  String writeUUID = "00000000-0000-0000-0000-000000000000";
  StructType sparkSchema =
      new StructType(
          new StructField[] {
            StructField.apply("foo", DataTypes.StringType, true, Metadata.empty())
          });

  TableInfo destinationTable =
      TableInfo.newBuilder(
              destinationTableId,
              StandardTableDefinition.newBuilder()
                  .setSchema(
                      Schema.of(
                          Field.newBuilder("foo", LegacySQLTypeName.STRING)
                              .setMode(Field.Mode.NULLABLE)
                              .build()))
                  .build())
          .build();
  TableInfo tempTable =
      TableInfo.newBuilder(
              TableId.of("dataset", "temp_table"),
              StandardTableDefinition.newBuilder()
                  .setSchema(
                      Schema.of(
                          Field.newBuilder("foo", LegacySQLTypeName.STRING)
                              .setMode(Field.Mode.NULLABLE)
                              .build()))
                  .build())
          .build();

  @Test
  public void testDeleteOnAbort_saveModeAppend() {
    when(bigQueryClient.tableExists(any())).thenReturn(true);
    when(bigQueryClient.getTable(any())).thenReturn(destinationTable);
    when(bigQueryClient.createTablePathForBigQueryStorage(any())).thenReturn("");
    BigQueryDirectDataSourceWriterContext ctx =
        createBigQueryDirectDataSourceWriterContext(SaveMode.Append);
    ctx.abort(null);
    verify(bigQueryClient, times(0)).deleteTable(any());
  }

  @Test
  public void testDeleteOnAbort_saveModeErrorIfExists() {
    when(bigQueryClient.tableExists(any())).thenReturn(true);
    when(bigQueryClient.getTable(any())).thenReturn(destinationTable);
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          BigQueryDirectDataSourceWriterContext ctx =
              createBigQueryDirectDataSourceWriterContext(SaveMode.ErrorIfExists);
        });
  }

  @Test
  public void testDeleteOnAbort_saveModeIgnore() {
    when(bigQueryClient.tableExists(any())).thenReturn(true);
    when(bigQueryClient.getTable(any())).thenReturn(destinationTable);
    when(bigQueryClient.createTablePathForBigQueryStorage(any())).thenReturn("");
    BigQueryDirectDataSourceWriterContext ctx =
        createBigQueryDirectDataSourceWriterContext(SaveMode.Ignore);
    ctx.abort(null);
    verify(bigQueryClient, times(0)).deleteTable(any());
  }

  @Test
  public void testDeleteOnAbort_saveModeOverwrite() {
    when(bigQueryClient.tableExists(any())).thenReturn(true);
    when(bigQueryClient.getTable(any())).thenReturn(destinationTable);
    when(bigQueryClient.createTempTable(any(), any())).thenReturn(tempTable);
    when(bigQueryClient.createTablePathForBigQueryStorage(any())).thenReturn("");
    BigQueryDirectDataSourceWriterContext ctx =
        createBigQueryDirectDataSourceWriterContext(SaveMode.Overwrite);
    ctx.abort(null);
    verify(bigQueryClient, times(1)).deleteTable(any());
  }

  @Test
  public void testDeleteOnAbort_newTable() {
    when(bigQueryClient.tableExists(destinationTableId)).thenReturn(false);
    when(bigQueryClient.createTable(any(), any(), any())).thenReturn(destinationTable);
    when(bigQueryClient.createTablePathForBigQueryStorage(any())).thenReturn("");
    BigQueryDirectDataSourceWriterContext ctx =
        createBigQueryDirectDataSourceWriterContext(SaveMode.Append);
    ctx.abort(null);
    verify(bigQueryClient, times(1)).deleteTable(any());
  }

  @Test
  public void streamingCommitPublishesOnlyTheStreamsForEachEpoch() {
    BigQueryDirectDataSourceWriterContext ctx = createPendingStreamWriter();
    when(batchCommit.call(any()))
        .thenReturn(
            BatchCommitWriteStreamsResponse.newBuilder()
                .setCommitTime(Timestamp.getDefaultInstance())
                .build());
    WriterCommitMessageContext[] first = {message(1, 0), message(1, 1)};
    ctx.onDataStreamingWriterCommit(0, new WriterCommitMessageContext[0]);
    ctx.onDataStreamingWriterCommit(1, first);
    ctx.onDataStreamingWriterCommit(1, first);
    ctx.onDataStreamingWriterCommit(2, new WriterCommitMessageContext[] {message(2, 0)});

    verify(batchCommit)
        .call(
            BatchCommitWriteStreamsRequest.newBuilder()
                .setParent("tablePath")
                .addWriteStreams("stream-1-0")
                .addWriteStreams("stream-1-1")
                .build());
    verify(batchCommit)
        .call(
            BatchCommitWriteStreamsRequest.newBuilder()
                .setParent("tablePath")
                .addWriteStreams("stream-2-0")
                .build());
    verifyNoMoreInteractions(batchCommit);
  }

  @Test
  public void streamingCommitPropagatesFailureAndAllowsRetry() {
    BigQueryDirectDataSourceWriterContext ctx = createPendingStreamWriter();
    when(batchCommit.call(any()))
        .thenReturn(BatchCommitWriteStreamsResponse.getDefaultInstance())
        .thenReturn(
            BatchCommitWriteStreamsResponse.newBuilder()
                .setCommitTime(Timestamp.getDefaultInstance())
                .build());
    WriterCommitMessageContext[] messages = {message(0, 0)};
    assertThrows(
        BigQueryConnectorException.class, () -> ctx.onDataStreamingWriterCommit(0, messages));
    ctx.onDataStreamingWriterCommit(0, messages);
    verify(batchCommit, times(2)).call(any());
  }

  @Test
  public void streamingWritersSkipUnchangedTableLabels() {
    ImmutableMap<String, String> labels = ImmutableMap.of("source", "spark");
    TableInfo previous =
        destinationTable.toBuilder().setLabels(ImmutableMap.of("source", "other")).build();
    TableInfo updated = destinationTable.toBuilder().setLabels(labels).build();
    when(bigQueryClient.tableExists(destinationTableId)).thenReturn(true);
    when(bigQueryClient.getTable(destinationTableId)).thenReturn(previous, updated);

    createBigQueryDirectDataSourceWriterContext(SaveMode.Append, true, labels, true);
    verify(bigQueryClient).update(argThat(table -> labels.equals(table.getLabels())));

    // A new writer for the next micro-batch sees the labels set by the first.
    createBigQueryDirectDataSourceWriterContext(SaveMode.Append, true, labels, true);
    verify(bigQueryClient).update(any());
  }

  @Test
  public void streamingLabelRetryDoesNotPublishAnEpochTwice() {
    mockPendingStreams();
    when(bigQueryClient.update(any()))
        .thenThrow(new IllegalStateException("label update failed"))
        .thenReturn(null);
    when(batchCommit.call(any()))
        .thenReturn(
            BatchCommitWriteStreamsResponse.newBuilder()
                .setCommitTime(Timestamp.getDefaultInstance())
                .build());
    ImmutableMap<String, String> labels = ImmutableMap.of("source", "spark");

    assertThrows(
        IllegalStateException.class,
        () -> {
          BigQueryDirectDataSourceWriterContext writer =
              createBigQueryDirectDataSourceWriterContext(SaveMode.Append, false, labels, true);
          writer.createWriterContextFactory();
          writer.onDataStreamingWriterCommit(0, new WriterCommitMessageContext[] {message(0, 0)});
        });
    BigQueryDirectDataSourceWriterContext retry =
        createBigQueryDirectDataSourceWriterContext(SaveMode.Append, false, labels, true);
    retry.createWriterContextFactory();
    retry.onDataStreamingWriterCommit(0, new WriterCommitMessageContext[] {message(0, 1)});

    verify(bigQueryClient, times(2)).update(any());
    verify(batchCommit).call(any());
  }

  @Test
  public void batchAtLeastOnceStillCopiesAndDeletesTemporaryTable() {
    BigQueryDirectDataSourceWriterContext ctx = createTemporaryTableWriter();
    when(bigQueryClient.deleteTable(tempTable.getTableId())).thenReturn(true);
    WriterCommitMessageContext[] messages = {message(7, 0)};
    ctx.commit(messages);

    InOrder order = inOrder(bigQueryClient);
    order
        .verify(bigQueryClient)
        .appendDestinationWithTemporary(tempTable.getTableId(), destinationTableId);
    order.verify(bigQueryClient).waitForJob(any(), eq(JobOperation.APPEND_TRANSACTION));
    order.verify(bigQueryClient).deleteTable(tempTable.getTableId());
    order.verify(bigQueryClient).update(any());
    order.verifyNoMoreInteractions();
  }

  @Test
  public void streamingAbortPreservesNewDestinationTable() {
    when(bigQueryClient.createTable(any(), any(), any())).thenReturn(destinationTable);
    ImmutableMap<String, String> labels = ImmutableMap.of("source", "spark");
    BigQueryDirectDataSourceWriterContext ctx =
        createBigQueryDirectDataSourceWriterContext(SaveMode.Append, true, labels, true);
    ctx.onDataStreamingWriterCommit(0, new WriterCommitMessageContext[] {message(0, 0)});
    ctx.onDataStreamingWriterAbort(1, new WriterCommitMessageContext[] {null});
    verify(bigQueryClient)
        .createTable(
            eq(destinationTableId),
            any(),
            argThat(options -> labels.equals(options.getBigQueryTableLabels())));
    verify(bigQueryClient, never()).update(any());
    verify(bigQueryClient, never()).deleteTable(any());
  }

  private BigQueryDirectWriterCommitMessageContext message(long epoch, int partition) {
    return new BigQueryDirectWriterCommitMessageContext(
        "stream-" + epoch + "-" + partition, partition, 0, epoch, "tablePath", 1, 10);
  }

  private BigQueryDirectDataSourceWriterContext createPendingStreamWriter() {
    mockPendingStreams();
    return createBigQueryDirectDataSourceWriterContext(
        SaveMode.Append, false, ImmutableMap.of(), true);
  }

  private void mockPendingStreams() {
    BigQueryWriteStub stub = mock(BigQueryWriteStub.class);
    when(stub.batchCommitWriteStreamsCallable()).thenReturn(batchCommit);
    when(bigQueryClientFactory.getBigQueryWriteClient())
        .thenReturn(BigQueryWriteClient.create(stub));
    when(bigQueryClient.tableExists(destinationTableId)).thenReturn(true);
    when(bigQueryClient.getTable(destinationTableId)).thenReturn(destinationTable);
    when(bigQueryClient.createTablePathForBigQueryStorage(destinationTableId))
        .thenReturn("tablePath");
  }

  private BigQueryDirectDataSourceWriterContext createTemporaryTableWriter() {
    when(bigQueryClient.tableExists(destinationTableId)).thenReturn(true);
    when(bigQueryClient.getTable(destinationTableId)).thenReturn(destinationTable);
    when(bigQueryClient.createTempTable(eq(destinationTableId), any())).thenReturn(tempTable);
    return createBigQueryDirectDataSourceWriterContext(
        SaveMode.Append, true, ImmutableMap.of("source", "spark"), false);
  }

  private BigQueryDirectDataSourceWriterContext createBigQueryDirectDataSourceWriterContext(
      SaveMode saveMode) {
    return createBigQueryDirectDataSourceWriterContext(saveMode, false);
  }

  private BigQueryDirectDataSourceWriterContext createBigQueryDirectDataSourceWriterContext(
      SaveMode saveMode, boolean writeAtLeastOnce) {
    return createBigQueryDirectDataSourceWriterContext(
        saveMode, writeAtLeastOnce, ImmutableMap.of(), false);
  }

  private BigQueryDirectDataSourceWriterContext createBigQueryDirectDataSourceWriterContext(
      SaveMode saveMode,
      boolean writeAtLeastOnce,
      ImmutableMap<String, String> labels,
      boolean streaming) {
    return new BigQueryDirectDataSourceWriterContext(
        bigQueryClient,
        bigQueryClientFactory,
        destinationTableId,
        writeUUID,
        saveMode,
        sparkSchema,
        bigqueryDataWriterHelperRetrySettings,
        Optional.absent(),
        true,
        labels,
        SchemaConvertersConfiguration.createDefault(),
        java.util.Optional.empty(),
        writeAtLeastOnce,
        PartitionOverwriteMode.STATIC,
        java.util.Optional.empty(),
        null,
        streaming);
  }
}
