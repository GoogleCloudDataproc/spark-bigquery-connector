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
package com.google.cloud.spark.bigquery;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.connector.common.ArrowUtil;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.cloud.bigquery.storage.v1.ArrowRecordBatch;
import com.google.cloud.bigquery.storage.v1.AvroRows;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions.ResponseCompressionCodec;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.spark.sql.catalyst.InternalRow;
import org.junit.Test;

public class ArrowBinaryIteratorTest {

  private static class SerializedArrowData {
    final ByteString schema;
    final byte[] batchBytes;

    SerializedArrowData(ByteString schema, byte[] batchBytes) {
      this.schema = schema;
      this.batchBytes = batchBytes;
    }
  }

  private static SerializedArrowData createBigIntArrowBatch(long... values) throws IOException {
    try (BufferAllocator allocator = ArrowUtil.newRootAllocator(64L * 1024 * 1024);
        BigIntVector vector = new BigIntVector("int_col", allocator);
        VectorSchemaRoot root = VectorSchemaRoot.of(vector)) {
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, baos)) {
        writer.start();
        int schemaLength = baos.size();

        vector.allocateNew(values.length);
        for (int i = 0; i < values.length; i++) {
          vector.set(i, values[i]);
        }
        vector.setValueCount(values.length);
        root.setRowCount(values.length);
        writer.writeBatch();
        writer.end();

        byte[] fullBytes = baos.toByteArray();
        ByteString schemaBytes = ByteString.copyFrom(fullBytes, 0, schemaLength);
        byte[] batchBytes = Arrays.copyOfRange(fullBytes, schemaLength, fullBytes.length);
        return new SerializedArrowData(schemaBytes, batchBytes);
      }
    }
  }

  private static byte[] compressLz4(byte[] input) {
    LZ4Compressor compressor = LZ4Factory.fastestInstance().fastCompressor();
    int maxLen = compressor.maxCompressedLength(input.length);
    byte[] compressed = new byte[maxLen];
    int compressedLen = compressor.compress(input, 0, input.length, compressed, 0, maxLen);
    return Arrays.copyOf(compressed, compressedLen);
  }

  @Test
  public void testDefaultMaxAllocationIsBounded() throws IOException {
    assertThat(ArrowBinaryIterator.DEFAULT_MAX_ALLOCATION).isEqualTo(500L * 1024 * 1024);

    SerializedArrowData data = createBigIntArrowBatch(10L, 20L, 30L);
    ReadRowsResponse response =
        ReadRowsResponse.newBuilder()
            .setArrowRecordBatch(
                ArrowRecordBatch.newBuilder()
                    .setSerializedRecordBatch(ByteString.copyFrom(data.batchBytes))
                    .build())
            .build();

    ArrowBinaryIterator iterator =
        new ArrowBinaryIterator(
            ImmutableList.of("int_col"),
            data.schema,
            response,
            Optional.empty(),
            Optional.empty(),
            ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED);

    assertThat(iterator.getAllocatorLimit()).isEqualTo(500L * 1024 * 1024);

    List<Long> values = new ArrayList<>();
    while (iterator.hasNext()) {
      InternalRow row = iterator.next();
      values.add(row.getLong(0));
    }
    assertThat(values).containsExactly(10L, 20L, 30L).inOrder();
    assertThat(iterator.isClosed()).isTrue();
    // Subsequent hasNext calls remain safe and idempotent after closing resources.
    assertThat(iterator.hasNext()).isFalse();
  }

  @Test
  public void testLz4CompressedArrowBatchRoundTrip() throws IOException {
    SerializedArrowData data = createBigIntArrowBatch(1L, 2L, 3L, 4L, 5L);
    byte[] compressed = compressLz4(data.batchBytes);

    ReadRowsResponse response =
        ReadRowsResponse.newBuilder()
            .setArrowRecordBatch(
                ArrowRecordBatch.newBuilder()
                    .setSerializedRecordBatch(ByteString.copyFrom(compressed))
                    .build())
            .setUncompressedByteSize(data.batchBytes.length)
            .build();

    ArrowBinaryIterator iterator =
        new ArrowBinaryIterator(
            ImmutableList.of("int_col"),
            data.schema,
            response,
            Optional.empty(),
            Optional.empty(),
            ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4);

    List<Long> values = new ArrayList<>();
    while (iterator.hasNext()) {
      values.add(iterator.next().getLong(0));
    }
    assertThat(values).containsExactly(1L, 2L, 3L, 4L, 5L).inOrder();
    assertThat(iterator.isClosed()).isTrue();
  }

  @Test
  public void testOversizedUncompressedByteSizeRejectedBeforeAllocation() throws IOException {
    SerializedArrowData data = createBigIntArrowBatch(42L);
    byte[] compressed = compressLz4(data.batchBytes);

    ReadRowsResponse craftedResponse =
        ReadRowsResponse.newBuilder()
            .setArrowRecordBatch(
                ArrowRecordBatch.newBuilder()
                    .setSerializedRecordBatch(ByteString.copyFrom(compressed))
                    .build())
            .setUncompressedByteSize((long) Integer.MAX_VALUE + 1L)
            .build();

    BigQueryConnectorException ex =
        assertThrows(
            BigQueryConnectorException.class,
            () ->
                new ArrowBinaryIterator(
                    ImmutableList.of("int_col"),
                    data.schema,
                    craftedResponse,
                    Optional.empty(),
                    Optional.empty(),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
    assertThat(ex).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(ex.getCause()).hasMessageThat().contains("exceeds maximum allowed size");
  }

  @Test
  public void testAllocatorEnforcesMaxAllocationAndCleansUpOnOom() throws IOException {
    long[] values = new long[2048]; // 16 KiB of int64 values
    for (int i = 0; i < values.length; i++) {
      values[i] = i;
    }
    SerializedArrowData data = createBigIntArrowBatch(values);
    ReadRowsResponse response =
        ReadRowsResponse.newBuilder()
            .setArrowRecordBatch(
                ArrowRecordBatch.newBuilder()
                    .setSerializedRecordBatch(ByteString.copyFrom(data.batchBytes))
                    .build())
            .build();

    // Limit allocator to 1 KiB so loading the 16 KiB batch exceeds the bound.
    ArrowBinaryIterator iterator =
        new ArrowBinaryIterator(
            ImmutableList.of("int_col"),
            data.schema,
            response,
            Optional.empty(),
            Optional.empty(),
            ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED,
            true,
            1024L);

    OutOfMemoryException oom = assertThrows(OutOfMemoryException.class, iterator::hasNext);
    assertThat(oom.getSuppressed()).isEmpty();
    assertThat(iterator.isClosed()).isTrue();
    assertThat(iterator.hasNext()).isFalse();
  }

  @Test
  public void testEarlyCloseReleasesResourcesCleanly() throws IOException {
    SerializedArrowData data = createBigIntArrowBatch(100L, 200L, 300L);
    ReadRowsResponse response =
        ReadRowsResponse.newBuilder()
            .setArrowRecordBatch(
                ArrowRecordBatch.newBuilder()
                    .setSerializedRecordBatch(ByteString.copyFrom(data.batchBytes))
                    .build())
            .build();

    try (ArrowBinaryIterator iterator =
        new ArrowBinaryIterator(
            ImmutableList.of("int_col"),
            data.schema,
            response,
            Optional.empty(),
            Optional.empty(),
            ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED)) {
      assertThat(iterator.hasNext()).isTrue();
      assertThat(iterator.next().getLong(0)).isEqualTo(100L);
      assertThat(iterator.isClosed()).isFalse();

      // Close before exhausting remaining rows; should release Arrow buffers and allocators
      // cleanly.
      iterator.close();
      assertThat(iterator.isClosed()).isTrue();
      assertThat(iterator.hasNext()).isFalse();
      // Repeated close is idempotent.
      iterator.close();
    }
  }

  @Test
  public void testNonPositiveMaxAllocationRejected() throws IOException {
    SerializedArrowData data = createBigIntArrowBatch(1L);
    ReadRowsResponse response =
        ReadRowsResponse.newBuilder()
            .setArrowRecordBatch(
                ArrowRecordBatch.newBuilder()
                    .setSerializedRecordBatch(ByteString.copyFrom(data.batchBytes))
                    .build())
            .build();

    assertThrows(
        IllegalArgumentException.class,
        () ->
            new ArrowBinaryIterator(
                ImmutableList.of("int_col"),
                data.schema,
                response,
                Optional.empty(),
                Optional.empty(),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED,
                true,
                0L));
  }

  @Test
  public void testGetBatchSizeInBytesSaturatesLargeUncompressedSizes() {
    ReadRowsResponseToInternalRowIteratorConverter arrowConverter =
        ReadRowsResponseToInternalRowIteratorConverter.arrow(
            ImmutableList.of("int_col"),
            ByteString.EMPTY,
            Optional.empty(),
            Optional.empty(),
            ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4);

    ReadRowsResponseToInternalRowIteratorConverter avroConverter =
        ReadRowsResponseToInternalRowIteratorConverter.avro(
            Schema.of(Field.of("int_col", LegacySQLTypeName.INTEGER)),
            ImmutableList.of("int_col"),
            "{}",
            Optional.empty(),
            Optional.empty(),
            SchemaConvertersConfiguration.createDefault(),
            ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4);

    ReadRowsResponse wrappingResponse =
        ReadRowsResponse.newBuilder()
            .setUncompressedByteSize((long) Integer.MAX_VALUE + 1L)
            .build();
    assertThat(arrowConverter.getBatchSizeInBytes(wrappingResponse)).isEqualTo(Integer.MAX_VALUE);
    assertThat(avroConverter.getBatchSizeInBytes(wrappingResponse)).isEqualTo(Integer.MAX_VALUE);

    ReadRowsResponse maxLongResponse =
        ReadRowsResponse.newBuilder().setUncompressedByteSize(Long.MAX_VALUE).build();
    assertThat(arrowConverter.getBatchSizeInBytes(maxLongResponse)).isEqualTo(Integer.MAX_VALUE);
    assertThat(avroConverter.getBatchSizeInBytes(maxLongResponse)).isEqualTo(Integer.MAX_VALUE);

    ReadRowsResponse uncompressedArrow =
        ReadRowsResponse.newBuilder()
            .setArrowRecordBatch(
                ArrowRecordBatch.newBuilder()
                    .setSerializedRecordBatch(ByteString.copyFrom(new byte[12]))
                    .build())
            .build();
    assertThat(arrowConverter.getBatchSizeInBytes(uncompressedArrow)).isEqualTo(12);

    ReadRowsResponse uncompressedAvro =
        ReadRowsResponse.newBuilder()
            .setAvroRows(
                AvroRows.newBuilder()
                    .setSerializedBinaryRows(ByteString.copyFrom(new byte[19]))
                    .build())
            .build();
    assertThat(avroConverter.getBatchSizeInBytes(uncompressedAvro)).isEqualTo(19);
  }
}
