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

import com.google.cloud.bigquery.storage.v1.ArrowRecordBatch;
import com.google.cloud.bigquery.storage.v1.AvroRows;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions.ResponseCompressionCodec;
import com.google.common.io.ByteStreams;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Exception;
import net.jpountz.lz4.LZ4Factory;
import org.junit.Test;

public class DecompressReadRowsResponseTest {

  private static byte[] compressLz4(byte[] input) {
    LZ4Compressor compressor = LZ4Factory.fastestInstance().fastCompressor();
    int maxCompressedLength = compressor.maxCompressedLength(input.length);
    byte[] compressed = new byte[maxCompressedLength];
    int compressedLength =
        compressor.compress(input, 0, input.length, compressed, 0, maxCompressedLength);
    return Arrays.copyOf(compressed, compressedLength);
  }

  private static ReadRowsResponse arrowResponse(byte[] payload, long uncompressedByteSize) {
    return ReadRowsResponse.newBuilder()
        .setArrowRecordBatch(
            ArrowRecordBatch.newBuilder()
                .setSerializedRecordBatch(ByteString.copyFrom(payload))
                .build())
        .setUncompressedByteSize(uncompressedByteSize)
        .build();
  }

  private static ReadRowsResponse avroResponse(byte[] payload, long uncompressedByteSize) {
    return ReadRowsResponse.newBuilder()
        .setAvroRows(
            AvroRows.newBuilder().setSerializedBinaryRows(ByteString.copyFrom(payload)).build())
        .setUncompressedByteSize(uncompressedByteSize)
        .build();
  }

  @Test
  public void testUncompressedArrowAndAvroRoundTrip() throws IOException {
    byte[] payload = "uncompressed-arrow-payload".getBytes(StandardCharsets.UTF_8);

    try (InputStream arrowUnspecified =
            DecompressReadRowsResponse.decompressArrowRecordBatch(
                arrowResponse(payload, 0),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED);
        InputStream arrowWithLz4Codec =
            DecompressReadRowsResponse.decompressArrowRecordBatch(
                arrowResponse(payload, 0),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4);
        InputStream avroUnspecified =
            DecompressReadRowsResponse.decompressAvroRecordBatch(
                avroResponse(payload, 0),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED)) {
      assertThat(ByteStreams.toByteArray(arrowUnspecified)).isEqualTo(payload);
      assertThat(ByteStreams.toByteArray(arrowWithLz4Codec)).isEqualTo(payload);
      assertThat(ByteStreams.toByteArray(avroUnspecified)).isEqualTo(payload);
    }
  }

  @Test
  public void testLz4CompressedArrowAndAvroRoundTrip() throws IOException {
    byte[] original =
        "repeated-payload-for-lz4-compression-repeated-payload-for-lz4-compression"
            .getBytes(StandardCharsets.UTF_8);
    byte[] compressed = compressLz4(original);

    try (InputStream arrowStream =
            DecompressReadRowsResponse.decompressArrowRecordBatch(
                arrowResponse(compressed, original.length),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4);
        InputStream avroStream =
            DecompressReadRowsResponse.decompressAvroRecordBatch(
                avroResponse(compressed, original.length),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4)) {
      assertThat(ByteStreams.toByteArray(arrowStream)).isEqualTo(original);
      assertThat(ByteStreams.toByteArray(avroStream)).isEqualTo(original);
    }
  }

  @Test
  public void testMinusOneUncompressedSentinelReturnsRawPayload() throws IOException {
    byte[] payload = "incompressible-payload".getBytes(StandardCharsets.UTF_8);

    try (InputStream arrowWithLz4 =
            DecompressReadRowsResponse.decompressArrowRecordBatch(
                arrowResponse(payload, -1L),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4);
        InputStream arrowUnspecified =
            DecompressReadRowsResponse.decompressArrowRecordBatch(
                arrowResponse(payload, -1L),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED);
        InputStream avroWithLz4 =
            DecompressReadRowsResponse.decompressAvroRecordBatch(
                avroResponse(payload, -1L),
                ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4)) {
      assertThat(ByteStreams.toByteArray(arrowWithLz4)).isEqualTo(payload);
      assertThat(ByteStreams.toByteArray(arrowUnspecified)).isEqualTo(payload);
      assertThat(ByteStreams.toByteArray(avroWithLz4)).isEqualTo(payload);
    }
  }

  @Test
  public void testInvalidNegativeUncompressedByteSizeRejected() {
    byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);

    IOException negTwo =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressArrowRecordBatch(
                    arrowResponse(payload, -2L),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
    assertThat(negTwo).hasMessageThat().contains("Invalid negative uncompressed byte size");

    IOException minLong =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressAvroRecordBatch(
                    avroResponse(payload, Long.MIN_VALUE),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED));
    assertThat(minLong).hasMessageThat().contains("Invalid negative uncompressed byte size");
  }

  @Test
  public void testOversizedAndWrappingUncompressedByteSizesRejected() {
    byte[] payload = compressLz4("small".getBytes(StandardCharsets.UTF_8));
    long[] invalidSizes =
        new long[] {
          (long) DecompressReadRowsResponse.MAX_UNCOMPRESSED_BYTE_SIZE + 1L,
          Integer.MAX_VALUE,
          (long) Integer.MAX_VALUE + 1L, // 0x8000_0000L: previously wrapped to negative int
          0x1_0000_0010L, // previously truncated to 16
          Long.MAX_VALUE
        };

    for (long invalidSize : invalidSizes) {
      IOException arrowEx =
          assertThrows(
              IOException.class,
              () ->
                  DecompressReadRowsResponse.decompressArrowRecordBatch(
                      arrowResponse(payload, invalidSize),
                      ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
      assertThat(arrowEx).hasMessageThat().contains("exceeds maximum allowed size");

      IOException avroEx =
          assertThrows(
              IOException.class,
              () ->
                  DecompressReadRowsResponse.decompressAvroRecordBatch(
                      avroResponse(payload, invalidSize),
                      ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
      assertThat(avroEx).hasMessageThat().contains("exceeds maximum allowed size");
    }
  }

  private static byte[] compressAllZeroPayload(int size) {
    byte[] zeros = new byte[size];
    return compressLz4(zeros);
  }

  @Test
  public void testExactMaxUncompressedByteSizeBoundaryAccepted() throws IOException {
    int maxSize = DecompressReadRowsResponse.MAX_UNCOMPRESSED_BYTE_SIZE;
    // Generate and compress in helper so the raw 128 MiB buffer is eligible for GC before
    // decompression allocates the output buffer.
    byte[] compressed = compressAllZeroPayload(maxSize);

    try (InputStream stream =
        DecompressReadRowsResponse.decompressArrowRecordBatch(
            arrowResponse(compressed, maxSize),
            ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4)) {
      byte[] chunk = new byte[64 * 1024];
      long totalRead = 0;
      int bytesRead;
      while ((bytesRead = stream.read(chunk)) != -1) {
        totalRead += bytesRead;
      }
      assertThat(totalRead).isEqualTo(maxSize);
    }
  }

  @Test
  public void testMissingOrNullCompressionCodecRejected() {
    byte[] compressed = compressLz4("hello".getBytes(StandardCharsets.UTF_8));

    IOException unspecifiedEx =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressArrowRecordBatch(
                    arrowResponse(compressed, 5),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_UNSPECIFIED));
    assertThat(unspecifiedEx).hasMessageThat().contains("Missing a compression codec");

    IOException nullEx =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressAvroRecordBatch(
                    avroResponse(compressed, 5), null));
    assertThat(nullEx).hasMessageThat().contains("Missing a compression codec");
  }

  @Test
  public void testMalformedAndTruncatedLz4PayloadThrowsIOException() {
    byte[] original =
        "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
            .getBytes(StandardCharsets.UTF_8);
    byte[] validCompressed = compressLz4(original);
    byte[] truncated = Arrays.copyOf(validCompressed, Math.max(1, validCompressed.length / 2));

    IOException truncatedEx =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressArrowRecordBatch(
                    arrowResponse(truncated, original.length),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
    assertThat(truncatedEx).hasCauseThat().isInstanceOf(LZ4Exception.class);

    // Crafted LZ4 token claiming a large literal length with no following bytes (tests input
    // bounds enforcement in LZ4SafeDecompressor).
    byte[] craftedOob = new byte[] {(byte) 0xF0, (byte) 0xFF, (byte) 0xFF};
    IOException craftedEx =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressArrowRecordBatch(
                    arrowResponse(craftedOob, 1024),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
    assertThat(craftedEx).hasCauseThat().isInstanceOf(LZ4Exception.class);
  }

  @Test
  public void testEmptyCompressedPayloadWithPositiveUncompressedSizeRejected() {
    IOException ex =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressArrowRecordBatch(
                    arrowResponse(new byte[0], 16),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
    assertThat(ex).isNotNull();
  }

  @Test
  public void testDecompressedSizeMismatchRejected() {
    byte[] original = "short".getBytes(StandardCharsets.UTF_8);
    byte[] compressed = compressLz4(original);

    // Claiming a larger uncompressedByteSize than the compressed stream actually yields.
    IOException largerClaimEx =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressArrowRecordBatch(
                    arrowResponse(compressed, original.length + 100),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
    assertThat(largerClaimEx)
        .hasMessageThat()
        .contains("does not match expected uncompressed byte size");

    // Claiming a smaller uncompressedByteSize than the compressed stream produces.
    IOException smallerClaimEx =
        assertThrows(
            IOException.class,
            () ->
                DecompressReadRowsResponse.decompressArrowRecordBatch(
                    arrowResponse(compressed, 2),
                    ResponseCompressionCodec.RESPONSE_COMPRESSION_CODEC_LZ4));
    assertThat(smallerClaimEx).hasCauseThat().isInstanceOf(LZ4Exception.class);
  }
}
