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

import static com.google.common.base.Optional.fromJavaUtil;

import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.bigquery.connector.common.BigQueryStorageReadRowsTracer;
import com.google.cloud.bigquery.connector.common.BigQueryTracerFactory;
import com.google.cloud.bigquery.connector.common.ReadRowsHelper;
import com.google.cloud.bigquery.connector.common.ReadSessionResponse;
import com.google.cloud.bigquery.storage.v1.ReadRowsRequest;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions.ResponseCompressionCodec;
import com.google.cloud.spark.bigquery.metrics.SparkBigQueryReadSessionMetrics;
import com.google.cloud.spark.bigquery.metrics.SparkMetricsSource;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;
import org.apache.spark.SparkEnv;
import org.apache.spark.TaskContext;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;

public class ArrowInputPartitionContext implements InputPartitionContext<ColumnarBatch> {

  private static final long serialVersionUID = -6698485693266257704L;

  private final BigQueryClientFactory bigQueryReadClientFactory;
  private final BigQueryTracerFactory tracerFactory;
  private List<String> streamNames;
  private final ReadRowsHelper.Options options;
  private final ImmutableList<String> selectedFields;
  private final ByteString serializedArrowSchema;
  private final com.google.common.base.Optional<StructType> userProvidedSchema;
  private final SparkBigQueryReadSessionMetrics sparkBigQueryReadSessionMetrics;
  private final ResponseCompressionCodec responseCompressionCodec;
  private final boolean enableTimestampRebase;
  private final long estimatedBytesScanned;

  public ArrowInputPartitionContext(
      BigQueryClientFactory bigQueryReadClientFactory,
      BigQueryTracerFactory tracerFactory,
      List<String> names,
      ReadRowsHelper.Options options,
      ImmutableList<String> selectedFields,
      ReadSessionResponse readSessionResponse,
      Optional<StructType> userProvidedSchema,
      SparkBigQueryReadSessionMetrics sparkBigQueryReadSessionMetrics,
      ResponseCompressionCodec responseCompressionCodec) {
    this(
        bigQueryReadClientFactory,
        tracerFactory,
        names,
        options,
        selectedFields,
        readSessionResponse,
        userProvidedSchema,
        sparkBigQueryReadSessionMetrics,
        responseCompressionCodec,
        true);
  }

  public ArrowInputPartitionContext(
      BigQueryClientFactory bigQueryReadClientFactory,
      BigQueryTracerFactory tracerFactory,
      List<String> names,
      ReadRowsHelper.Options options,
      ImmutableList<String> selectedFields,
      ReadSessionResponse readSessionResponse,
      Optional<StructType> userProvidedSchema,
      SparkBigQueryReadSessionMetrics sparkBigQueryReadSessionMetrics,
      ResponseCompressionCodec responseCompressionCodec,
      boolean enableTimestampRebase) {
    this.bigQueryReadClientFactory = bigQueryReadClientFactory;
    this.streamNames = names;
    this.options = options;
    this.selectedFields = selectedFields;
    this.serializedArrowSchema =
        readSessionResponse.getReadSession().getArrowSchema().getSerializedSchema();
    this.estimatedBytesScanned =
        readSessionResponse.getReadSession().getEstimatedTotalBytesScanned();
    this.tracerFactory = tracerFactory;
    this.userProvidedSchema = fromJavaUtil(userProvidedSchema);
    this.sparkBigQueryReadSessionMetrics = sparkBigQueryReadSessionMetrics;
    this.responseCompressionCodec = responseCompressionCodec;
    this.enableTimestampRebase = enableTimestampRebase;
  }

  /** Reads this partition with the factory registered with {@link PartitionReaderFactory}. */
  public InputPartitionReaderContext<ColumnarBatch> createPartitionReaderContext() {
    return createPartitionReaderContext(PartitionReaderFactory.get());
  }

  /**
   * Reads this partition with the given factory instead of the registered one.
   *
   * <p>An engine that reads some scans with its own reader and leaves others on the connector's
   * reader can call this from its own Spark {@code PartitionReaderFactory}. Spark serializes that
   * factory with each scan's RDD, so the choice is made per scan and doesn't depend on the factory
   * registered for the whole JVM.
   *
   * @param factory the factory that creates the reader context for this partition
   */
  public InputPartitionReaderContext<ColumnarBatch> createPartitionReaderContext(
      PartitionReaderFactory factory) {
    Preconditions.checkNotNull(factory, "factory");
    SparkMetricsSource sparkMetricsSource = new SparkMetricsSource();

    TaskContext.get()
        .registerAccumulator(sparkBigQueryReadSessionMetrics.getBytesReadAccumulator());
    TaskContext.get().registerAccumulator(sparkBigQueryReadSessionMetrics.getRowsReadAccumulator());
    TaskContext.get()
        .registerAccumulator(sparkBigQueryReadSessionMetrics.getParseTimeAccumulator());
    TaskContext.get().registerAccumulator(sparkBigQueryReadSessionMetrics.getScanTimeAccumulator());

    SparkEnv.get().metricsSystem().registerSource(sparkMetricsSource);
    BigQueryStorageReadRowsTracer tracer =
        tracerFactory.newReadRowsTracer(
            Joiner.on(",").join(streamNames),
            sparkMetricsSource,
            Optional.of(sparkBigQueryReadSessionMetrics));
    List<ReadRowsRequest.Builder> readRowsRequests =
        streamNames.stream()
            .map(name -> ReadRowsRequest.newBuilder().setReadStream(name))
            .collect(Collectors.toList());
    ReadRowsHelper readRowsHelper =
        new ReadRowsHelper(bigQueryReadClientFactory, readRowsRequests, options);
    tracer.startStream();
    try {
      Iterator<ReadRowsResponse> readRowsResponses = readRowsHelper.readRows();
      return factory.createReaderContext(
          readRowsResponses,
          serializedArrowSchema,
          readRowsHelper,
          selectedFields,
          tracer,
          userProvidedSchema.toJavaUtil(),
          options.numBackgroundThreads(),
          responseCompressionCodec,
          enableTimestampRebase);
    } catch (Throwable t) {
      readRowsHelper.close();
      throw t;
    }
  }

  @Override
  public boolean supportColumnarReads() {
    return true;
  }

  @Override
  public OptionalLong getEstimatedBytesScanned() {
    return OptionalLong.of(estimatedBytesScanned);
  }
}
