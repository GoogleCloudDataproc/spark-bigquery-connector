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

import com.google.cloud.bigquery.storage.v1.AppendRowsRequest;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteGrpc;
import com.google.cloud.bigquery.storage.v1.CreateWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.FinalizeWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.FinalizeWriteStreamResponse;
import com.google.cloud.bigquery.storage.v1.GetWriteStreamRequest;
import com.google.cloud.bigquery.storage.v1.WriteStream;
import com.google.protobuf.Int64Value;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * In-process gRPC {@link BigQueryWriteGrpc.BigQueryWriteImplBase} fake that records {@code
 * AppendRows} batch row counts and offsets for direct-write unit tests.
 */
public final class RecordingBigQueryWriteService extends BigQueryWriteGrpc.BigQueryWriteImplBase {
  private static final class RecordedBatch {
    final int rowCount;
    final long offset;

    RecordedBatch(int rowCount, long offset) {
      this.rowCount = rowCount;
      this.offset = offset;
    }
  }

  private final String location;
  private final List<RecordedBatch> batches = Collections.synchronizedList(new ArrayList<>());
  private final AtomicLong totalRowsReceived = new AtomicLong();
  private final AtomicInteger createWriteStreamCount = new AtomicInteger();
  private final AtomicInteger finalizeWriteStreamCount = new AtomicInteger();

  public RecordingBigQueryWriteService(String location) {
    this.location = location;
  }

  public void reset() {
    batches.clear();
    totalRowsReceived.set(0);
    createWriteStreamCount.set(0);
    finalizeWriteStreamCount.set(0);
  }

  public List<Integer> getBatchRowCounts() {
    synchronized (batches) {
      return batches.stream().map(batch -> batch.rowCount).collect(Collectors.toList());
    }
  }

  public List<Long> getBatchOffsets() {
    synchronized (batches) {
      return batches.stream().map(batch -> batch.offset).collect(Collectors.toList());
    }
  }

  public int getCreateWriteStreamCount() {
    return createWriteStreamCount.get();
  }

  public int getFinalizeWriteStreamCount() {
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
