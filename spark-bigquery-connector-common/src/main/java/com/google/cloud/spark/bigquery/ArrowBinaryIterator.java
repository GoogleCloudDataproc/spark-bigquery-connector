/*
 * Copyright 2018 Google Inc. All Rights Reserved.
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
package com.google.cloud.spark.bigquery;

import com.google.cloud.bigquery.connector.common.ArrowReaderIterator;
import com.google.cloud.bigquery.connector.common.ArrowUtil;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.cloud.bigquery.connector.common.BigQueryStorageReadRowsTracer;
import com.google.cloud.bigquery.connector.common.DecompressReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions.ResponseCompressionCodec;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.arrow.compression.CommonsCompressionFactory;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;

public class ArrowBinaryIterator implements Iterator<InternalRow>, AutoCloseable {

  @VisibleForTesting static final long DEFAULT_MAX_ALLOCATION = 500L * 1024 * 1024;
  private final Optional<BigQueryStorageReadRowsTracer> bigQueryStorageReadRowsTracer;
  private final RootAllocator rootAllocator;
  private final BufferAllocator allocator;
  private final ArrowStreamReader arrowStreamReader;
  private boolean closed = false;
  ArrowReaderIterator arrowReaderIterator;
  Iterator<InternalRow> currentIterator;
  List<String> columnsInOrder;
  Map<String, StructField> userProvidedFieldMap;
  private final boolean enableTimestampRebase;

  public ArrowBinaryIterator(
      List<String> columnsInOrder,
      ByteString schema,
      ReadRowsResponse readRowsResponse,
      Optional<StructType> userProvidedSchema,
      Optional<BigQueryStorageReadRowsTracer> bigQueryStorageReadRowsTracer,
      ResponseCompressionCodec responseCompressionCodec) {
    this(
        columnsInOrder,
        schema,
        readRowsResponse,
        userProvidedSchema,
        bigQueryStorageReadRowsTracer,
        responseCompressionCodec,
        true);
  }

  public ArrowBinaryIterator(
      List<String> columnsInOrder,
      ByteString schema,
      ReadRowsResponse readRowsResponse,
      Optional<StructType> userProvidedSchema,
      Optional<BigQueryStorageReadRowsTracer> bigQueryStorageReadRowsTracer,
      ResponseCompressionCodec responseCompressionCodec,
      boolean enableTimestampRebase) {
    this(
        columnsInOrder,
        schema,
        readRowsResponse,
        userProvidedSchema,
        bigQueryStorageReadRowsTracer,
        responseCompressionCodec,
        enableTimestampRebase,
        DEFAULT_MAX_ALLOCATION);
  }

  @VisibleForTesting
  ArrowBinaryIterator(
      List<String> columnsInOrder,
      ByteString schema,
      ReadRowsResponse readRowsResponse,
      Optional<StructType> userProvidedSchema,
      Optional<BigQueryStorageReadRowsTracer> bigQueryStorageReadRowsTracer,
      ResponseCompressionCodec responseCompressionCodec,
      boolean enableTimestampRebase,
      long maxAllocation) {
    Preconditions.checkArgument(
        maxAllocation > 0, "maxAllocation must be positive, got: %s", maxAllocation);

    InputStream decompressedBatch;
    try {
      decompressedBatch =
          DecompressReadRowsResponse.decompressArrowRecordBatch(
              readRowsResponse, responseCompressionCodec);
    } catch (IOException e) {
      throw new BigQueryConnectorException(
          "Failed to decode Arrow binary for a ReadRowsResponse", e);
    }

    RootAllocator createdRootAllocator = null;
    BufferAllocator createdChildAllocator = null;
    ArrowStreamReader createdStreamReader = null;
    try {
      createdRootAllocator = ArrowUtil.newRootAllocator(maxAllocation);
      createdChildAllocator =
          createdRootAllocator.newChildAllocator("ArrowBinaryIterator", 0, maxAllocation);
      SequenceInputStream bytesWithSchemaStream =
          new SequenceInputStream(
              new ByteArrayInputStream(schema.toByteArray()), decompressedBatch);
      createdStreamReader =
          new ArrowStreamReader(
              bytesWithSchemaStream, createdChildAllocator, CommonsCompressionFactory.INSTANCE);

      List<StructField> userProvidedFieldList =
          Arrays.stream(userProvidedSchema.orElse(new StructType()).fields())
              .collect(Collectors.toList());

      this.userProvidedFieldMap =
          userProvidedFieldList.stream()
              .collect(Collectors.toMap(StructField::name, Function.identity()));

      this.rootAllocator = createdRootAllocator;
      this.allocator = createdChildAllocator;
      this.arrowStreamReader = createdStreamReader;
      this.arrowReaderIterator = new ArrowReaderIterator(createdStreamReader);
      this.currentIterator = ImmutableList.<InternalRow>of().iterator();
      this.columnsInOrder = columnsInOrder;
      this.bigQueryStorageReadRowsTracer = bigQueryStorageReadRowsTracer;
      this.enableTimestampRebase = enableTimestampRebase;
    } catch (RuntimeException e) {
      if (createdStreamReader != null) {
        closeQuietly(createdStreamReader, e);
      } else {
        closeQuietly(decompressedBatch, e);
      }
      closeQuietly(createdChildAllocator, e);
      closeQuietly(createdRootAllocator, e);
      throw e;
    }
  }

  @VisibleForTesting
  long getAllocatorLimit() {
    return allocator.getLimit();
  }

  @VisibleForTesting
  boolean isClosed() {
    return closed;
  }

  @Override
  public boolean hasNext() {
    if (closed) {
      return false;
    }
    while (!currentIterator.hasNext()) {
      try {
        if (!arrowReaderIterator.hasNext()) {
          close();
          return false;
        }
        currentIterator = toArrowRows(arrowReaderIterator.next(), columnsInOrder);
      } catch (RuntimeException e) {
        closeResourcesOnError(e);
        throw e;
      }
    }

    return currentIterator.hasNext();
  }

  @Override
  public InternalRow next() {
    return currentIterator.next();
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    Exception failure = null;
    try {
      arrowStreamReader.close();
    } catch (Exception e) {
      failure = e;
    }
    try {
      allocator.close();
    } catch (Exception e) {
      if (failure == null) {
        failure = e;
      } else {
        failure.addSuppressed(e);
      }
    }
    try {
      rootAllocator.close();
    } catch (Exception e) {
      if (failure == null) {
        failure = e;
      } else {
        failure.addSuppressed(e);
      }
    }
    if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    }
    if (failure != null) {
      throw new BigQueryConnectorException("Failed to close Arrow resources", failure);
    }
  }

  private void closeResourcesOnError(RuntimeException primary) {
    if (closed) {
      return;
    }
    closed = true;
    closeQuietly(arrowStreamReader, primary);
    closeQuietly(allocator, primary);
    closeQuietly(rootAllocator, primary);
  }

  private static void closeQuietly(AutoCloseable closeable, RuntimeException primary) {
    if (closeable == null) {
      return;
    }
    try {
      closeable.close();
    } catch (Exception suppressed) {
      primary.addSuppressed(suppressed);
    }
  }

  private Iterator<InternalRow> toArrowRows(VectorSchemaRoot root, List<String> namesInOrder) {
    ColumnVector[] columns =
        namesInOrder.stream()
            .map(name -> root.getVector(name))
            .map(
                vector ->
                    ArrowSchemaConverter.newArrowSchemaConverter(
                        vector, userProvidedFieldMap.get(vector.getName()), enableTimestampRebase))
            .collect(Collectors.toList())
            .toArray(new ColumnVector[0]);

    ColumnarBatch batch = new ColumnarBatch(columns);
    batch.setNumRows(root.getRowCount());
    bigQueryStorageReadRowsTracer.ifPresent(tracer -> tracer.rowsParseFinished(root.getRowCount()));
    return batch.rowIterator();
  }
}
