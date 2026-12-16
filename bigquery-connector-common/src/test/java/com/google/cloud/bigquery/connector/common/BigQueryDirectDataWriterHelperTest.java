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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.cloud.bigquery.storage.v1.AppendRowsRequest;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteGrpc;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteSettings;
import com.google.cloud.bigquery.storage.v1.CreateWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.FinalizeWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.FinalizeWriteStreamResponse;
import com.google.cloud.bigquery.storage.v1.GetWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.cloud.bigquery.storage.v1.ProtoSchema;
import com.google.cloud.bigquery.storage.v1.StreamWriter;
import com.google.cloud.bigquery.storage.v1.WriteStream;
import com.google.common.base.Optional;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Int64Value;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.threeten.bp.Duration;

public class BigQueryDirectDataWriterHelperTest {

  private static final int MAX_GRPC_MESSAGE_BYTES = 64 * 1024 * 1024;
  private static final ProtoSchema SINGLE_INT64_PROTO_SCHEMA =
      ProtoSchema.newBuilder()
          .setProtoDescriptor(
              DescriptorProto.newBuilder()
                  .setName("Row")
                  .addField(
                      FieldDescriptorProto.newBuilder()
                          .setName("id")
                          .setNumber(1)
                          .setType(FieldDescriptorProto.Type.TYPE_INT64)
                          .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                          .build())
                  .build())
          .build();
  private static final RetrySettings TEST_RETRY_SETTINGS =
      RetrySettings.newBuilder()
          .setMaxAttempts(1)
          .setTotalTimeout(Duration.ofSeconds(30))
          .setInitialRpcTimeout(Duration.ofSeconds(30))
          .setMaxRpcTimeout(Duration.ofSeconds(30))
          .setInitialRetryDelay(Duration.ofMillis(10))
          .setMaxRetryDelay(Duration.ofMillis(10))
          .build();

  private static String serverName;
  private static RecordingBigQueryWriteService writeService;
  private static Server server;
  private static ManagedChannel channel;
  private static BigQueryWriteClient writeClient;

  private BigQueryClientFactory writeClientFactory;
  private String tablePath;

  @BeforeClass
  public static void startServer() throws IOException {
    serverName = "bq-write-test-" + UUID.randomUUID();
    // Use a unique location so StreamWriter's static multiplexing pool is isolated to this class.
    writeService = new RecordingBigQueryWriteService("test-location-" + UUID.randomUUID());
    server =
        InProcessServerBuilder.forName(serverName)
            .directExecutor()
            .maxInboundMessageSize(MAX_GRPC_MESSAGE_BYTES)
            .addService(writeService)
            .build()
            .start();
    // Keep the channel and writeClient open across all tests in this class because StreamWriter's
    // static connection pool (used when writeAtLeastOnce=true) reuses connections per location.
    channel =
        InProcessChannelBuilder.forName(serverName)
            .directExecutor()
            .maxInboundMessageSize(MAX_GRPC_MESSAGE_BYTES)
            .build();
    BigQueryWriteSettings settings =
        BigQueryWriteSettings.newBuilder()
            .setTransportChannelProvider(
                FixedTransportChannelProvider.create(GrpcTransportChannel.create(channel)))
            .setCredentialsProvider(NoCredentialsProvider.create())
            .build();
    writeClient = BigQueryWriteClient.create(settings);
  }

  @AfterClass
  public static void stopServer() throws InterruptedException {
    if (writeClient != null) {
      writeClient.close();
      writeClient.awaitTermination(10, TimeUnit.SECONDS);
    }
    if (channel != null) {
      channel.shutdownNow();
      channel.awaitTermination(10, TimeUnit.SECONDS);
    }
    if (server != null) {
      server.shutdownNow();
      server.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Before
  public void setUp() {
    writeService.reset();
    tablePath =
        "projects/test-project-" + UUID.randomUUID() + "/datasets/test_dataset/tables/test_table";
    writeClientFactory = mock(BigQueryClientFactory.class);
    when(writeClientFactory.getBigQueryWriteClient()).thenReturn(writeClient);
  }

  @Test
  public void testDefaultBatching_narrowRows() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);

    // 2-byte payload + 32-byte per-row overhead = 34 bytes/row -> 558,823 rows fit in 19,000,000.
    ByteString narrowRow = ByteString.copyFrom(new byte[] {0x08, 0x01});
    for (int i = 0; i < 600_000; i++) {
      helper.addRow(narrowRow);
    }
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(558_823, 41_177).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 558_823L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(600_000L);
    assertThat(stats.getBytesWritten()).isEqualTo(2_400_000L);
  }

  @Test
  public void testDefaultBatching_emptyRows() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);

    // 0-byte payload + 32-byte per-row overhead = 32 bytes/row -> 593,750 rows fit in 19,000,000.
    for (int i = 0; i < 593_751; i++) {
      helper.addRow(ByteString.EMPTY);
    }
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(593_750, 1).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 593_750L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(593_751L);
    assertThat(stats.getBytesWritten()).isEqualTo(1_187_502L);
  }

  @Test
  public void testDefaultBatching_mediumRows() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);

    // 50-byte payload + 32-byte per-row overhead = 82 bytes/row -> 231,707 rows fit in 19,000,000.
    ByteString mediumRow = ByteString.copyFrom(new byte[50]);
    for (int i = 0; i < 382_811; i++) {
      helper.addRow(mediumRow);
    }
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(231_707, 151_104).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 231_707L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(382_811L);
    assertThat(stats.getBytesWritten()).isEqualTo(19_906_172L);
  }

  @Test
  public void testDefaultBatching_wideRows() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);

    // 1,000,000-byte payload + 32-byte overhead = 1,000,032 bytes/row -> 18 rows fit in 19,000,000.
    ByteString wideRow = ByteString.copyFrom(new byte[1_000_000]);
    for (int i = 0; i < 20; i++) {
      helper.addRow(wideRow);
    }
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(18, 2).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 18L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(20L);
  }

  @Test
  public void testDefaultBatching_writeAtLeastOnce() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            true);

    ByteString narrowRow = ByteString.copyFrom(new byte[] {0x08, 0x01});
    for (int i = 0; i < 600_000; i++) {
      helper.addRow(narrowRow);
    }
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(helper.getWriteStreamName()).isEqualTo(tablePath + "/_default");
    assertThat(writeService.getCreateWriteStreamCount()).isEqualTo(0);
    assertThat(writeService.getFinalizeWriteStreamCount()).isEqualTo(0);
    assertThat(writeService.getBatchRowCounts()).containsExactly(558_823, 41_177).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(-1L, -1L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(600_000L);
    assertThat(stats.getBytesWritten()).isEqualTo(2_400_000L);
  }

  @Test
  public void testSingleRowExceedingDefaultCapWithinApiMaxSentAlone() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);

    ByteString smallRow = ByteString.copyFrom(new byte[10]);
    // 19,500,000-byte payload + 32-byte overhead exceeds the 19,000,000 default cap,
    // but fits within StreamWriter.getApiMaxRequestBytes() (20 MiB).
    ByteString largeRow = ByteString.copyFrom(new byte[19_500_000]);
    helper.addRow(smallRow);
    helper.addRow(largeRow);
    helper.addRow(smallRow);
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(1, 1, 1).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 1L, 2L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(3L);
  }

  @Test
  public void testSingleRowAtApiMaxBoundarySucceeds() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);

    ByteString exactBoundaryRow =
        createRowForTargetProtoDataSize(StreamWriter.getApiMaxRequestBytes());
    helper.addRow(exactBoundaryRow);
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(1);
    assertThat(writeService.getBatchOffsets()).containsExactly(0L);
    assertThat(stats.getRowCount()).isEqualTo(1L);
  }

  @Test
  public void testSingleRowExceedingApiMaxThrowsIOExceptionWithoutFlushingBufferedRows()
      throws IOException {
    long apiMaxRequestBytes = StreamWriter.getApiMaxRequestBytes();
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);
    try {
      helper.addRow(ByteString.copyFrom(new byte[10]));
      ByteString oversizedRow = createRowForTargetProtoDataSize(apiMaxRequestBytes + 1);
      IOException exception = assertThrows(IOException.class, () -> helper.addRow(oversizedRow));

      assertThat(exception)
          .hasMessageThat()
          .isEqualTo(
              String.format(
                  "A single row of size %d bytes exceeded the maximum of %d bytes for an"
                      + " append-rows-request size",
                  apiMaxRequestBytes + 1, apiMaxRequestBytes));
      assertThat(writeService.getBatchRowCounts()).isEmpty();
    } finally {
      helper.abort();
    }
  }

  @Test
  public void testSingleRowEqualToDefaultCapSucceeds() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false);

    // 18,999,968-byte payload + 32-byte overhead = 19,000,000 == default cap.
    ByteString maxRow = ByteString.copyFrom(new byte[18_999_968]);
    helper.addRow(maxRow);
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(1);
    assertThat(stats.getRowCount()).isEqualTo(1L);
  }

  @Test
  public void testCustomMaxAppendRowsRequestBytes_narrowRows() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false,
            1_000L);

    // 10-byte payload + 32-byte per-row overhead = 42 bytes/row -> 23 rows fit in 1,000 bytes.
    ByteString row = ByteString.copyFrom(new byte[10]);
    for (int i = 0; i < 50; i++) {
      helper.addRow(row);
    }
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(23, 23, 4).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 23L, 46L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(50L);
    assertThat(stats.getBytesWritten()).isEqualTo(600L);
  }

  @Test
  public void testCustomMaxAppendRowsRequestBytes_writeAtLeastOnce() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            true,
            1_000L);

    ByteString row = ByteString.copyFrom(new byte[10]);
    for (int i = 0; i < 50; i++) {
      helper.addRow(row);
    }
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(23, 23, 4).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(-1L, -1L, -1L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(50L);
    assertThat(stats.getBytesWritten()).isEqualTo(600L);
  }

  @Test
  public void testSingleRowExceedingCustomCapFlushesPriorBatchAndSendsAlone() throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false,
            100L);

    // 15-byte payload + 32-byte overhead = 47 bytes/row -> two rows (94 bytes) fit in 100 bytes.
    ByteString smallRow = ByteString.copyFrom(new byte[15]);
    // 120-byte payload + 32-byte overhead = 152 > 100, but fits within the API max.
    ByteString largeRow = ByteString.copyFrom(new byte[120]);
    helper.addRow(smallRow);
    helper.addRow(smallRow);
    helper.addRow(largeRow);
    helper.addRow(smallRow);
    helper.addRow(smallRow);
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(2, 1, 2).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 2L, 3L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(5L);
    // Exact ProtoRows wire sizes: (1+1+15)*2 + (1+1+120) + (1+1+15)*2 = 34 + 122 + 34 = 190 bytes.
    assertThat(stats.getBytesWritten()).isEqualTo(190L);
  }

  @Test
  public void testSingleRowExceedingCustomCapWithEmptyBufferSendsAloneWithoutEmptyBatch()
      throws IOException {
    BigQueryDirectDataWriterHelper helper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false,
            100L);

    ByteString largeRow = ByteString.copyFrom(new byte[120]);
    helper.addRow(largeRow);
    helper.addRow(largeRow);
    WriteStreamStatistics stats = helper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(1, 1).inOrder();
    assertThat(writeService.getBatchOffsets()).containsExactly(0L, 1L).inOrder();
    assertThat(stats.getRowCount()).isEqualTo(2L);
    assertThat(stats.getBytesWritten()).isEqualTo(244L);
  }

  private static ByteString createRowForTargetProtoDataSize(long targetProtoDataSizeBytes) {
    // Measure protobuf framing overhead for a large single-row ProtoData message near 20 MiB
    // (both ProtoRows and ProtoData length varints are 4 bytes in the 2 MiB..256 MiB range).
    ByteString probe = ByteString.copyFrom(new byte[20_000_000]);
    int probeOverhead =
        AppendRowsRequest.ProtoData.newBuilder()
                .setWriterSchema(SINGLE_INT64_PROTO_SCHEMA)
                .setRows(ProtoRows.newBuilder().addSerializedRows(probe))
                .build()
                .getSerializedSize()
            - probe.size();
    ByteString row =
        ByteString.copyFrom(new byte[(int) (targetProtoDataSizeBytes - probeOverhead)]);
    int actualProtoDataSize =
        AppendRowsRequest.ProtoData.newBuilder()
            .setWriterSchema(SINGLE_INT64_PROTO_SCHEMA)
            .setRows(ProtoRows.newBuilder().addSerializedRows(row))
            .build()
            .getSerializedSize();
    assertThat((long) actualProtoDataSize).isEqualTo(targetProtoDataSizeBytes);
    return row;
  }

  @Test
  public void testInvalidMaxAppendRowsRequestBytesThrowsIllegalArgumentException() {
    long apiMaxRequestBytes = StreamWriter.getApiMaxRequestBytes();
    for (long invalidCap : new long[] {0L, -1L, apiMaxRequestBytes + 1}) {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new BigQueryDirectDataWriterHelper(
                      writeClientFactory,
                      tablePath,
                      SINGLE_INT64_PROTO_SCHEMA,
                      TEST_RETRY_SETTINGS,
                      Optional.absent(),
                      0,
                      false,
                      invalidCap));
      assertThat(exception).hasMessageThat().contains("maxAppendRowsRequestBytes");
    }
    assertThat(writeService.getCreateWriteStreamCount()).isEqualTo(0);
  }

  @Test
  public void testBoundaryMaxAppendRowsRequestBytesAccepted() throws IOException {
    BigQueryDirectDataWriterHelper minCapHelper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false,
            1L);
    minCapHelper.abort();

    BigQueryDirectDataWriterHelper maxCapHelper =
        new BigQueryDirectDataWriterHelper(
            writeClientFactory,
            tablePath,
            SINGLE_INT64_PROTO_SCHEMA,
            TEST_RETRY_SETTINGS,
            Optional.absent(),
            0,
            false,
            StreamWriter.getApiMaxRequestBytes());
    maxCapHelper.addRow(ByteString.copyFrom(new byte[] {0x08, 0x01}));
    WriteStreamStatistics stats = maxCapHelper.finalizeStream();

    assertThat(writeService.getBatchRowCounts()).containsExactly(1);
    assertThat(stats.getRowCount()).isEqualTo(1L);
  }

  private static final class RecordedBatch {
    final int rowCount;
    final long offset;

    RecordedBatch(int rowCount, long offset) {
      this.rowCount = rowCount;
      this.offset = offset;
    }
  }

  private static final class RecordingBigQueryWriteService
      extends BigQueryWriteGrpc.BigQueryWriteImplBase {
    private final String location;
    private final List<RecordedBatch> batches = Collections.synchronizedList(new ArrayList<>());
    private final AtomicLong totalRowsReceived = new AtomicLong();
    private final AtomicInteger createWriteStreamCount = new AtomicInteger();
    private final AtomicInteger finalizeWriteStreamCount = new AtomicInteger();

    RecordingBigQueryWriteService(String location) {
      this.location = location;
    }

    void reset() {
      batches.clear();
      totalRowsReceived.set(0);
      createWriteStreamCount.set(0);
      finalizeWriteStreamCount.set(0);
    }

    List<Integer> getBatchRowCounts() {
      synchronized (batches) {
        return batches.stream().map(batch -> batch.rowCount).collect(Collectors.toList());
      }
    }

    List<Long> getBatchOffsets() {
      synchronized (batches) {
        return batches.stream().map(batch -> batch.offset).collect(Collectors.toList());
      }
    }

    int getCreateWriteStreamCount() {
      return createWriteStreamCount.get();
    }

    int getFinalizeWriteStreamCount() {
      return finalizeWriteStreamCount.get();
    }

    @Override
    public void createWriteStream(
        CreateWriteStreamRequest request, StreamObserver<WriteStream> responseObserver) {
      createWriteStreamCount.incrementAndGet();
      WriteStream stream =
          WriteStream.newBuilder()
              .setName(request.getParent() + "/streams/test-stream")
              .setType(request.getWriteStream().getType())
              .setLocation(location)
              .build();
      responseObserver.onNext(stream);
      responseObserver.onCompleted();
    }

    @Override
    public void getWriteStream(
        GetWriteStreamRequest request, StreamObserver<WriteStream> responseObserver) {
      WriteStream stream =
          WriteStream.newBuilder().setName(request.getName()).setLocation(location).build();
      responseObserver.onNext(stream);
      responseObserver.onCompleted();
    }

    @Override
    public StreamObserver<AppendRowsRequest> appendRows(
        StreamObserver<AppendRowsResponse> responseObserver) {
      return new StreamObserver<AppendRowsRequest>() {
        @Override
        public void onNext(AppendRowsRequest request) {
          int rowCount = request.getProtoRows().getRows().getSerializedRowsCount();
          long offset = request.hasOffset() ? request.getOffset().getValue() : -1L;
          batches.add(new RecordedBatch(rowCount, offset));
          totalRowsReceived.addAndGet(rowCount);

          AppendRowsResponse.AppendResult.Builder resultBuilder =
              AppendRowsResponse.AppendResult.newBuilder();
          if (request.hasOffset()) {
            resultBuilder.setOffset(Int64Value.of(offset));
          }
          responseObserver.onNext(
              AppendRowsResponse.newBuilder().setAppendResult(resultBuilder.build()).build());
        }

        @Override
        public void onError(Throwable t) {
          // Stream closed with error by client; no further responses needed.
        }

        @Override
        public void onCompleted() {
          responseObserver.onCompleted();
        }
      };
    }

    @Override
    public void finalizeWriteStream(
        FinalizeWriteStreamRequest request,
        StreamObserver<FinalizeWriteStreamResponse> responseObserver) {
      finalizeWriteStreamCount.incrementAndGet();
      responseObserver.onNext(
          FinalizeWriteStreamResponse.newBuilder().setRowCount(totalRowsReceived.get()).build());
      responseObserver.onCompleted();
    }
  }
}
