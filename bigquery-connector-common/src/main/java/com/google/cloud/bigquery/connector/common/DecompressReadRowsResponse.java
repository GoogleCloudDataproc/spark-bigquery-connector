package com.google.cloud.bigquery.connector.common;

import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions.ResponseCompressionCodec;
import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import net.jpountz.lz4.LZ4Exception;
import net.jpountz.lz4.LZ4Factory;
import net.jpountz.lz4.LZ4SafeDecompressor;

public class DecompressReadRowsResponse {

  @VisibleForTesting static final int MAX_UNCOMPRESSED_BYTE_SIZE = 128 * 1024 * 1024;

  public static InputStream decompressArrowRecordBatch(
      ReadRowsResponse response, ResponseCompressionCodec compressionCodec) throws IOException {
    ByteString responseBytes = response.getArrowRecordBatch().getSerializedRecordBatch();
    return decompressRecordBatchInternal(response, compressionCodec, responseBytes);
  }

  public static InputStream decompressAvroRecordBatch(
      ReadRowsResponse response, ResponseCompressionCodec compressionCodec) throws IOException {
    ByteString responseBytes = response.getAvroRows().getSerializedBinaryRows();
    return decompressRecordBatchInternal(response, compressionCodec, responseBytes);
  }

  private static InputStream decompressRecordBatchInternal(
      ReadRowsResponse response,
      ResponseCompressionCodec compressionCodec,
      ByteString responseBytes)
      throws IOException {
    // step 1: read and validate uncompressed_byte_size
    // https://cloud.google.com/java/docs/reference/google-cloud-bigquerystorage/latest/com.google.cloud.bigquery.storage.v1.ReadRowsResponse#com_google_cloud_bigquery_storage_v1_ReadRowsResponse_getUncompressedByteSize__
    long uncompressedByteSize = response.getUncompressedByteSize();
    if (uncompressedByteSize < -1) {
      throw new IOException(
          String.format("Invalid negative uncompressed byte size: %d", uncompressedByteSize));
    }
    if (uncompressedByteSize <= 0) {
      // 0 (unset/uncompressed) or -1 (compression would not reduce size): return directly
      return responseBytes.newInput();
    }
    if (uncompressedByteSize > MAX_UNCOMPRESSED_BYTE_SIZE) {
      throw new IOException(
          String.format(
              "Uncompressed byte size %d exceeds maximum allowed size %d",
              uncompressedByteSize, MAX_UNCOMPRESSED_BYTE_SIZE));
    }

    int expectedUncompressedSize = Math.toIntExact(uncompressedByteSize);

    // step 2: decompress using the compression codec
    // If the uncompressed byte size is set, then we want to decompress it, using the specified
    // compression codec.
    if (compressionCodec == null) {
      throw new IOException("Missing a compression codec to decode a compressed ReadRowsResponse.");
    }
    switch (compressionCodec) {
      case RESPONSE_COMPRESSION_CODEC_LZ4:
        // decompress LZ4 using safeDecompressor (LZ4_decompress_safe) so compressed input bounds
        // are always enforced. Keep LZ4Factory initialization lazy because lz4-java is a provided
        // dependency and uncompressed reads should not require it on the classpath.
        // https://github.com/lz4/lz4-java
        byte[] compressed = responseBytes.toByteArray();
        LZ4Factory factory = LZ4Factory.fastestInstance();
        LZ4SafeDecompressor decompressor = factory.safeDecompressor();
        byte[] decompressed = new byte[expectedUncompressedSize];
        int actualDecompressedSize;
        try {
          actualDecompressedSize =
              decompressor.decompress(
                  compressed, 0, compressed.length, decompressed, 0, expectedUncompressedSize);
        } catch (LZ4Exception e) {
          throw new IOException("Failed to decompress LZ4 ReadRowsResponse", e);
        }
        if (actualDecompressedSize != expectedUncompressedSize) {
          throw new IOException(
              String.format(
                  "Decompressed byte size %d does not match expected uncompressed byte size %d",
                  actualDecompressedSize, expectedUncompressedSize));
        }
        return new ByteArrayInputStream(decompressed);
      case RESPONSE_COMPRESSION_CODEC_UNSPECIFIED:
      default:
        // error! the response claims that it was compressed, but you did not specify which
        // compression codec to use.
        throw new IOException(
            "Missing a compression codec to decode a compressed ReadRowsResponse.");
    }
  }
}
