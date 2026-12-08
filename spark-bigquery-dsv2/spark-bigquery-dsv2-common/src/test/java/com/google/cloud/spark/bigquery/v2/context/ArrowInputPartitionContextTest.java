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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.bigquery.connector.common.BigQueryStorageReadRowsTracer;
import com.google.cloud.bigquery.connector.common.BigQueryTracerFactory;
import com.google.cloud.bigquery.connector.common.ReadRowsHelper;
import com.google.cloud.bigquery.connector.common.ReadSessionResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions.ResponseCompressionCodec;
import com.google.cloud.spark.bigquery.metrics.SparkBigQueryReadSessionMetrics;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.util.Optional;
import org.apache.spark.TaskContext;
import org.apache.spark.TaskContext$;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class ArrowInputPartitionContextTest {

  private static final ImmutableList<String> SELECTED_FIELDS = ImmutableList.of("a", "b");
  private static final int NUM_BACKGROUND_THREADS = 3;

  // createPartitionReaderContext() needs a SparkEnv (for the metrics system) and a TaskContext
  // (for the accumulators). A local SparkSession provides a real SparkEnv.
  private static SparkSession spark;

  @BeforeClass
  public static void startSpark() {
    spark =
        SparkSession.builder()
            .master("local[1]")
            .appName(ArrowInputPartitionContextTest.class.getName())
            .getOrCreate();
  }

  @AfterClass
  public static void stopSpark() {
    if (spark != null) {
      spark.stop();
    }
  }

  @Before
  public void setTaskContext() {
    // The TaskContext setter is private[spark]. Calling it through the companion object is the
    // only way to read a partition on the test thread without running a Spark job.
    TaskContext$.MODULE$.setTaskContext(mock(TaskContext.class));
  }

  @After
  public void tearDown() {
    TaskContext$.MODULE$.unset();
    PartitionReaderFactory.register(null);
  }

  // TODO: test with and without response compression!
  @Test
  public void testSerializability() throws IOException {
    new ObjectOutputStream(new ByteArrayOutputStream())
        .writeObject(
            new ArrowInputPartitionContext(
                /* bigQueryClientFactory= */ null,
                /* tracerFactory= */ null,
                Lists.newArrayList("streamName"),
                new ReadRowsHelper.Options(
                    /* maxRetries= */ 5,
                    Optional.of("endpoint"),
                    /* backgroundParsingThreads= */ 5,
                    /* prebufferResponses= */ 1),
                null,
                new ReadSessionResponse(ReadSession.getDefaultInstance(), null),
                null,
                null,
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED));
  }

  @Test
  public void testCreatePartitionReaderContextUsesGivenFactory() {
    PartitionReaderFactory registered = mock(PartitionReaderFactory.class);
    PartitionReaderFactory.register(registered);
    PartitionReaderFactory given = mock(PartitionReaderFactory.class);
    InputPartitionReaderContext<ColumnarBatch> expected = mockReaderContext();
    when(given.createReaderContext(
            any(), any(), any(), any(), any(), any(), anyInt(), any(), anyBoolean()))
        .thenReturn(expected);

    InputPartitionReaderContext<ColumnarBatch> actual =
        newContext().createPartitionReaderContext(given);

    assertThat(actual).isSameInstanceAs(expected);
    verify(given)
        .createReaderContext(
            any(),
            eq(ByteString.EMPTY),
            any(),
            eq(SELECTED_FIELDS),
            any(),
            eq(Optional.empty()),
            eq(NUM_BACKGROUND_THREADS),
            eq(ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4),
            eq(false));
    verify(registered, never())
        .createReaderContext(
            any(), any(), any(), any(), any(), any(), anyInt(), any(), anyBoolean());
  }

  @Test
  public void testCreatePartitionReaderContextWithoutFactoryUsesRegisteredFactory() {
    PartitionReaderFactory registered = mock(PartitionReaderFactory.class);
    InputPartitionReaderContext<ColumnarBatch> expected = mockReaderContext();
    when(registered.createReaderContext(
            any(), any(), any(), any(), any(), any(), anyInt(), any(), anyBoolean()))
        .thenReturn(expected);
    PartitionReaderFactory.register(registered);

    assertThat(newContext().createPartitionReaderContext()).isSameInstanceAs(expected);
  }

  @Test
  public void testCreatePartitionReaderContextRejectsNullFactory() {
    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () -> newContext().createPartitionReaderContext((PartitionReaderFactory) null));
    assertThat(e).hasMessageThat().isEqualTo("factory");
  }

  @SuppressWarnings("unchecked")
  private static InputPartitionReaderContext<ColumnarBatch> mockReaderContext() {
    return mock(InputPartitionReaderContext.class);
  }

  private static ArrowInputPartitionContext newContext() {
    BigQueryTracerFactory tracerFactory = mock(BigQueryTracerFactory.class);
    when(tracerFactory.newReadRowsTracer(any(), any(), any()))
        .thenReturn(mock(BigQueryStorageReadRowsTracer.class));
    return new ArrowInputPartitionContext(
        mock(BigQueryClientFactory.class),
        tracerFactory,
        // No streams, so ReadRowsHelper.readRows() returns an empty iterator without calling
        // BigQuery.
        ImmutableList.of(),
        new ReadRowsHelper.Options(
            /* maxRetries= */ 5,
            Optional.empty(),
            NUM_BACKGROUND_THREADS,
            /* prebufferResponses= */ 1),
        SELECTED_FIELDS,
        new ReadSessionResponse(ReadSession.getDefaultInstance(), null),
        Optional.empty(),
        mock(SparkBigQueryReadSessionMetrics.class),
        ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4,
        /* enableTimestampRebase= */ false);
  }
}
