/*
 * Copyright 2026 Google Inc. All Rights Reserved.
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
package com.google.cloud.spark.bigquery.v2;

import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.*;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import com.google.cloud.spark.bigquery.write.context.BigQueryDirectWriterCommitMessageContext;
import com.google.cloud.spark.bigquery.write.context.DataSourceWriterContext;
import com.google.cloud.spark.bigquery.write.context.WriterCommitMessageContext;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.ProvisionException;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.connector.write.streaming.StreamingWrite;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.Test;

public class BigQueryStreamingWriteTest {

  private static final TableId DESTINATION = TableId.of("project", "dataset", "destination");
  private final BigQueryClient client = mock(BigQueryClient.class);

  @Test
  public void atLeastOnceUsesDestinationAcrossEpochsAndAborts() {
    StreamingWrite write = directWriteBuilder().buildForStreaming();
    // Spark 3.1 and 3.2 reuse the writer, asking it for a factory for each epoch.
    write.createStreamingWriterFactory(null);
    write.commit(0, messages(0));
    write.createStreamingWriterFactory(null);
    write.abort(1, new WriterCommitMessage[] {null});
    write.createStreamingWriterFactory(null);
    write.commit(1, messages(1));
    // A continuous writer can also commit the next epoch with the same factory.
    write.commit(2, messages(2));

    verify(client).createTablePathForBigQueryStorage(DESTINATION);
    verify(client, never()).createTempTable(any(), any());
    verify(client, never()).appendDestinationWithTemporary(any(), any());
    verify(client, never()).deleteTable(any());
  }

  @Test
  public void atLeastOnceUsesDestinationWithNewWriterPerBatch() {
    BigQueryWriteBuilder builder = directWriteBuilder();
    for (long epoch = 0; epoch < 2; epoch++) {
      StreamingWrite write = builder.buildForStreaming();
      write.createStreamingWriterFactory(null);
      write.commit(epoch, messages(epoch));
    }

    verify(client, times(2)).createTablePathForBigQueryStorage(DESTINATION);
    verify(client, never()).createTempTable(any(), any());
  }

  @Test
  public void atLeastOnceAppliesLabelsBeforeWorkersCanAppend() {
    BigQueryWriteBuilder builder = directWriteBuilder(ImmutableMap.of("source", "spark"));
    when(client.update(any()))
        .thenThrow(new IllegalStateException("label update failed"))
        .thenReturn(null);

    assertThrows(ProvisionException.class, builder::buildForStreaming);
    verify(client, never()).createTablePathForBigQueryStorage(any());
    StreamingWrite write = builder.buildForStreaming();
    verify(client, times(2)).update(any());
    write.createStreamingWriterFactory(null);
    write.commit(0, messages(0));
    write.commit(0, messages(0));

    verify(client, times(2)).update(any());
    verify(client, never()).appendDestinationWithTemporary(any(), any());
  }

  @Test
  public void directStreamingOverwriteFailsBeforeTouchingBigQuery() {
    BigQueryWriteBuilder builder = directWriteBuilder();
    assertThrows(IllegalArgumentException.class, () -> builder.truncate().buildForStreaming());
    verifyNoInteractions(client);
  }

  private WriterCommitMessage[] messages(long epoch) {
    return new WriterCommitMessage[] {
      new Spark31BigQueryWriterCommitMessage(
          new BigQueryDirectWriterCommitMessageContext(
              "_default", 0, 0, epoch, "destination", 1, 10))
    };
  }

  private BigQueryWriteBuilder directWriteBuilder() {
    return directWriteBuilder(ImmutableMap.of());
  }

  private BigQueryWriteBuilder directWriteBuilder(ImmutableMap<String, String> labels) {
    StandardTableDefinition definition =
        StandardTableDefinition.of(Schema.of(Field.of("id", LegacySQLTypeName.INTEGER)));
    when(client.getTable(DESTINATION)).thenReturn(TableInfo.of(DESTINATION, definition));
    when(client.tableExists(DESTINATION)).thenReturn(true);
    when(client.createTablePathForBigQueryStorage(DESTINATION)).thenReturn("destination");
    TableId temporary = TableId.of("project", "dataset", "temporary");
    when(client.createTempTable(eq(DESTINATION), any()))
        .thenReturn(TableInfo.of(temporary, definition));
    when(client.deleteTable(temporary)).thenReturn(true, false);
    SparkBigQueryConfig config = mock(SparkBigQueryConfig.class);
    when(config.getTableId()).thenReturn(DESTINATION);
    when(config.getWriteMethod()).thenReturn(SparkBigQueryConfig.WriteMethod.DIRECT);
    when(config.isWriteAtLeastOnce()).thenReturn(true);
    when(config.getBigQueryTableLabels()).thenReturn(labels);
    Injector injector =
        Guice.createInjector(
            binder -> {
              binder.bind(SparkBigQueryConfig.class).toInstance(config);
              binder.bind(BigQueryClient.class).toInstance(client);
              binder
                  .bind(BigQueryClientFactory.class)
                  .toInstance(mock(BigQueryClientFactory.class));
              binder.bind(SparkSession.class).toInstance(mock(SparkSession.class));
            });
    LogicalWriteInfo info = mock(LogicalWriteInfo.class);
    when(info.schema()).thenReturn(new StructType().add("id", DataTypes.LongType, true));
    return new BigQueryWriteBuilder(injector, info, SaveMode.Append);
  }

  @Test
  public void abortHandlesMissingPartitionMessages() {
    DataSourceWriterContext context = mock(DataSourceWriterContext.class);
    WriterCommitMessageContext committed = mock(WriterCommitMessageContext.class);
    BigQueryStreamingWrite write = new BigQueryStreamingWrite(context);

    write.abort(
        4, new WriterCommitMessage[] {new Spark31BigQueryWriterCommitMessage(committed), null});

    verify(context)
        .onDataStreamingWriterAbort(4, new WriterCommitMessageContext[] {committed, null});
  }
}
