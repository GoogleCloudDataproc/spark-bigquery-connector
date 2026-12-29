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
package com.google.cloud.spark.bigquery.write.context;

import static com.google.cloud.spark.bigquery.ProtobufUtils.toProtoSchema;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.bigquery.connector.common.ComparisonResult;
import com.google.cloud.bigquery.connector.common.JobOperation;
import com.google.cloud.bigquery.storage.v1.BatchCommitWriteStreamsRequest;
import com.google.cloud.bigquery.storage.v1.BatchCommitWriteStreamsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.ProtoSchema;
import com.google.cloud.spark.bigquery.PartitionOverwriteMode;
import com.google.cloud.spark.bigquery.SchemaConverters;
import com.google.cloud.spark.bigquery.SchemaConvertersConfiguration;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import com.google.cloud.spark.bigquery.SparkBigQueryUtil;
import com.google.cloud.spark.bigquery.metrics.SparkBigQueryConnectorMetricsUtils;
import com.google.common.base.Optional;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BigQueryDirectDataSourceWriterContext implements DataSourceWriterContext {

  final Logger logger = LoggerFactory.getLogger(BigQueryDirectDataSourceWriterContext.class);

  private final BigQueryClient bigQueryClient;
  private final BigQueryClientFactory writeClientFactory;
  private final TableId destinationTableId;
  private final StructType sparkSchema;
  private final ProtoSchema protoSchema;
  private final String writeUUID;
  private final RetrySettings bigqueryDataWriterHelperRetrySettings;
  private final Optional<String> traceId;
  private final boolean enableModeCheckForSchemaFields;
  private final ImmutableMap<String, String> tableLabels;

  private final BigQueryTable tableToWrite;
  private final String tablePathForBigQueryStorage;
  private final SchemaConvertersConfiguration schemaConvertersConfiguration;
  private final Optional<String> destinationTableKmsKeyName;
  private final boolean writeAtLeastOnce;
  private final boolean streaming;

  private BigQueryWriteClient writeClient;
  private Optional<TableInfo> tableInfo = Optional.absent();

  private PartitionOverwriteMode overwriteMode;

  enum WritingMode {
    IGNORE_INPUTS,
    APPEND_AT_LEAST_ONCE,
    OVERWRITE,
    ALL_ELSE
  }

  private WritingMode writingMode = WritingMode.ALL_ELSE;
  private final SparkContext sparkContext;
  private long lastCommittedEpochId = -1;

  private static StructType normalizeCdcColumns(StructType schema) {
    boolean hasCdc = Arrays.stream(schema.fields()).anyMatch(SparkBigQueryUtil::isCdcPseudoColumn);
    if (!hasCdc) {
      return schema;
    }
    StructField[] fields =
        Arrays.stream(schema.fields())
            .map(
                f -> {
                  String nameUpper = f.name().toUpperCase(Locale.ENGLISH);
                  if (SparkBigQueryUtil.isCdcPseudoColumn(f)) {
                    return new StructField(nameUpper, f.dataType(), f.nullable(), f.metadata());
                  }
                  return f;
                })
            .toArray(StructField[]::new);
    return new StructType(fields);
  }

  private boolean hasCdcColumns(Schema bigQuerySchema) {
    return bigQuerySchema.getFields().stream().anyMatch(BigQueryUtil::isCdcPseudoColumn);
  }

  private boolean hasPrimaryKey(TableInfo tableInfo) {
    if (tableInfo == null || !(tableInfo.getDefinition() instanceof StandardTableDefinition)) {
      return false;
    }
    try {
      StandardTableDefinition stdDef = (StandardTableDefinition) tableInfo.getDefinition();
      return stdDef.getTableConstraints() != null
          && stdDef.getTableConstraints().getPrimaryKey() != null;
    } catch (NoSuchMethodError | Exception e) {
      // Fallback if google-cloud-bigquery version doesn't support getTableConstraints or throws
    }
    return true; // Default to true if unable to check
  }

  public BigQueryDirectDataSourceWriterContext(
      BigQueryClient bigQueryClient,
      BigQueryClientFactory bigQueryWriteClientFactory,
      TableId destinationTableId,
      String writeUUID,
      SaveMode saveMode,
      StructType sparkSchema,
      RetrySettings bigqueryDataWriterHelperRetrySettings,
      Optional<String> traceId,
      boolean enableModeCheckForSchemaFields,
      ImmutableMap<String, String> tableLabels,
      SchemaConvertersConfiguration schemaConvertersConfiguration,
      java.util.Optional<String> destinationTableKmsKeyName,
      boolean writeAtLeastOnce,
      PartitionOverwriteMode overwriteMode,
      java.util.Optional<ImmutableList<String>> clusteredFields,
      SparkContext sparkContext)
      throws IllegalArgumentException {
    this(
        bigQueryClient,
        bigQueryWriteClientFactory,
        destinationTableId,
        writeUUID,
        saveMode,
        sparkSchema,
        bigqueryDataWriterHelperRetrySettings,
        traceId,
        enableModeCheckForSchemaFields,
        tableLabels,
        schemaConvertersConfiguration,
        destinationTableKmsKeyName,
        writeAtLeastOnce,
        overwriteMode,
        clusteredFields,
        sparkContext,
        false /* streaming */);
  }

  BigQueryDirectDataSourceWriterContext(
      BigQueryClient bigQueryClient,
      BigQueryClientFactory bigQueryWriteClientFactory,
      TableId destinationTableId,
      String writeUUID,
      SaveMode saveMode,
      StructType sparkSchema,
      RetrySettings bigqueryDataWriterHelperRetrySettings,
      Optional<String> traceId,
      boolean enableModeCheckForSchemaFields,
      ImmutableMap<String, String> tableLabels,
      SchemaConvertersConfiguration schemaConvertersConfiguration,
      java.util.Optional<String> destinationTableKmsKeyName,
      boolean writeAtLeastOnce,
      PartitionOverwriteMode overwriteMode,
      java.util.Optional<ImmutableList<String>> clusteredFields,
      SparkContext sparkContext,
      boolean streaming) {
    this.bigQueryClient = bigQueryClient;
    this.writeClientFactory = bigQueryWriteClientFactory;
    this.destinationTableId = destinationTableId;
    this.writeUUID = writeUUID;
    this.sparkSchema = normalizeCdcColumns(sparkSchema);
    this.bigqueryDataWriterHelperRetrySettings = bigqueryDataWriterHelperRetrySettings;
    this.traceId = traceId;
    this.enableModeCheckForSchemaFields = enableModeCheckForSchemaFields;
    this.tableLabels = tableLabels;
    this.schemaConvertersConfiguration = schemaConvertersConfiguration;
    this.destinationTableKmsKeyName = Optional.fromJavaUtil(destinationTableKmsKeyName);
    this.writeAtLeastOnce = writeAtLeastOnce;
    this.streaming = streaming;
    this.sparkContext = sparkContext;
    Schema bigQuerySchema =
        SchemaConverters.from(this.schemaConvertersConfiguration)
            .toBigQuerySchema(this.sparkSchema);
    if (hasCdcColumns(bigQuerySchema)) {
      StructField changeTypeField =
          Arrays.stream(this.sparkSchema.fields())
              .filter(f -> f.name().equals("_CHANGE_TYPE"))
              .findFirst()
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          "CDC writes require the _CHANGE_TYPE column to be present in the schema."));
      if (!changeTypeField.dataType().equals(DataTypes.StringType)) {
        throw new IllegalArgumentException("CDC _CHANGE_TYPE column must be of type String");
      }
      if (saveMode != SaveMode.Append) {
        throw new IllegalArgumentException("CDC can only be used with SaveMode.Append");
      }
      if (!writeAtLeastOnce) {
        throw new IllegalArgumentException(
            "CDC is only supported when writeMethod is DIRECT and writeAtLeastOnce is true.");
      }
      if (destinationTableId.getTable().contains("$")) {
        throw new IllegalArgumentException(
            "CDC cannot be used with a partition decorator ($). Write to the base table.");
      }
    }
    try {
      this.protoSchema = toProtoSchema(this.sparkSchema);
    } catch (IllegalArgumentException e) {
      throw new BigQueryConnectorException.InvalidSchemaException(
          "Could not convert Spark schema to protobuf descriptor", e);
    }
    this.tableToWrite =
        getOrCreateTable(saveMode, destinationTableId, bigQuerySchema, clusteredFields);
    this.tablePathForBigQueryStorage =
        bigQueryClient.createTablePathForBigQueryStorage(tableToWrite.getTableId());

    if (!writingMode.equals(WritingMode.IGNORE_INPUTS)) {
      this.writeClient = writeClientFactory.getBigQueryWriteClient();
    }
    this.overwriteMode = overwriteMode;
  }

  /**
   * This function determines whether the destination table exists: if it doesn't, we will create a
   * table and Spark will directly write to it.
   *
   * @param saveMode the SaveMode supplied by the user.
   * @param destinationTableId the TableId, as was supplied by the user
   * @param bigQuerySchema the bigQuery schema
   * @return The TableId to which Spark will do the writing: whether that is the destinationTableID
   *     or the temporaryTableId.
   */
  private BigQueryTable getOrCreateTable(
      SaveMode saveMode,
      TableId destinationTableId,
      Schema bigQuerySchema,
      java.util.Optional<ImmutableList<String>> clusteredFields)
      throws IllegalArgumentException {
    if (bigQueryClient.tableExists(destinationTableId)) {
      TableInfo destinationTable = bigQueryClient.getTable(destinationTableId);
      Schema tableSchema = destinationTable.getDefinition().getSchema();
      Schema sourceSchemaForValidation = bigQuerySchema;
      if (hasCdcColumns(bigQuerySchema)) {
        sourceSchemaForValidation =
            Schema.of(
                bigQuerySchema.getFields().stream()
                    .filter(f -> !BigQueryUtil.isCdcPseudoColumn(f))
                    .collect(Collectors.toList()));
      }
      ComparisonResult schemaWritableResult =
          BigQueryUtil.schemaWritable(
              sourceSchemaForValidation, // sourceSchema
              tableSchema, // destinationSchema
              false, // regardFieldOrder
              enableModeCheckForSchemaFields);
      Preconditions.checkArgument(
          schemaWritableResult.valuesAreEqual(),
          new BigQueryConnectorException.InvalidSchemaException(
              "Destination table's schema is not compatible with dataframe's schema. "
                  + schemaWritableResult.makeMessage()));
      if (hasCdcColumns(bigQuerySchema)) {
        if (!hasPrimaryKey(destinationTable)) {
          throw new IllegalArgumentException("CDC requires a primary key on the destination table");
        }
      }
      switch (saveMode) {
        case Append:
          // A label failure after publishing could cause Spark to replay an entire epoch.
          // Newly created tables receive their labels in createTable below.
          if (streaming
              && !tableLabels.isEmpty()
              && !tableLabels.equals(destinationTable.getLabels())) {
            updateTableLabels(destinationTable);
          }
          if (writeAtLeastOnce) {
            // A streaming factory can span several epochs. A shared temporary table would mix
            // their rows and be deleted by the first commit. Use the destination default stream.
            if (streaming || hasCdcColumns(bigQuerySchema)) {
              writingMode = WritingMode.ALL_ELSE;
              return new BigQueryTable(destinationTable.getTableId(), false);
            }
            writingMode = WritingMode.APPEND_AT_LEAST_ONCE;
            return new BigQueryTable(
                bigQueryClient.createTempTable(destinationTableId, tableSchema).getTableId(), true);
          }
          break;
        case Overwrite:
          writingMode = WritingMode.OVERWRITE;
          return new BigQueryTable(
              bigQueryClient.createTempTable(destinationTableId, tableSchema).getTableId(), true);
        case Ignore:
          writingMode = WritingMode.IGNORE_INPUTS;
          break;
        case ErrorIfExists:
          throw new IllegalArgumentException("Table already exists in BigQuery");
      }
      return new BigQueryTable(destinationTable.getTableId(), false);
    } else {
      if (hasCdcColumns(bigQuerySchema)) {
        throw new IllegalArgumentException("CDC can only be written to an existing table");
      }
      return new BigQueryTable(
          bigQueryClient
              .createTable(
                  destinationTableId,
                  bigQuerySchema,
                  BigQueryClient.CreateTableOptions.of(
                      destinationTableKmsKeyName.toJavaUtil(), tableLabels, clusteredFields))
              .getTableId(),
          true);
    }
  }

  @Override
  public DataWriterContextFactory<InternalRow> createWriterContextFactory() {
    return new BigQueryDirectDataWriterContextFactory(
        writeClientFactory,
        tablePathForBigQueryStorage,
        sparkSchema,
        protoSchema,
        writingMode.equals(WritingMode.IGNORE_INPUTS),
        bigqueryDataWriterHelperRetrySettings,
        traceId,
        writeAtLeastOnce);
  }

  @Override
  public void onDataWriterCommit(WriterCommitMessageContext message) {}

  @Override
  public synchronized void onDataStreamingWriterCommit(
      long epochId, WriterCommitMessageContext[] messages) {
    // Spark may repeat a commit callback. Only acknowledge an epoch after BigQuery succeeds.
    if (epochId <= lastCommittedEpochId) {
      return;
    }
    // An empty append can have no partitions and hence no pending streams to publish.
    if (messages.length > 0) {
      commit(messages);
    }
    lastCommittedEpochId = epochId;
  }

  @Override
  public void onDataStreamingWriterAbort(long epochId, WriterCommitMessageContext[] messages) {
    // Pending streams expire uncommitted. Acknowledged default-stream rows cannot be rolled back.
    // In either case the destination can contain data from earlier epochs.
    logger.warn("Aborting epoch {} of direct write {}", epochId, writeUUID);
  }

  /**
   * This function will determine, based on the WritingMode: if in IGNORE_INPUTS mode, no work is to
   * be done; otherwise all streams will be batch committed using the BigQuery Storage Write API,
   * and then: if in OVERWRITE mode, the overwriteDestinationWithTemporary function from
   * BigQueryClient will be called to replace the destination table with all the data from the
   * temporary table; if in OVERWRITE mode with dynamic partitions enabled,
   * overwriteDestinationWithTemporaryDynamicPartitons from BigQueryClient will be called to replace
   * the required partitions;if in ALL_ELSE mode no more work needs to be done.
   *
   * @see WritingMode
   * @see BigQueryClient#overwriteDestinationWithTemporary(TableId temporaryTableId, TableId
   *     destinationTableId)
   * @param messages the BigQueryWriterCommitMessage array returned by the BigQueryDataWriter's.
   */
  @Override
  public void commit(WriterCommitMessageContext[] messages) {
    if (writingMode.equals(WritingMode.IGNORE_INPUTS)) return;
    logger.info(
        "BigQuery DataSource writer {} committed with messages:\n{}",
        writeUUID,
        Arrays.toString(messages));
    long bytesWritten = 0;
    if (!writeAtLeastOnce) {
      BatchCommitWriteStreamsRequest.Builder batchCommitWriteStreamsRequest =
          BatchCommitWriteStreamsRequest.newBuilder().setParent(tablePathForBigQueryStorage);
      for (WriterCommitMessageContext message : messages) {
        bytesWritten += ((BigQueryDirectWriterCommitMessageContext) message).getBytesWritten();
        batchCommitWriteStreamsRequest.addWriteStreams(
            ((BigQueryDirectWriterCommitMessageContext) message).getWriteStreamName());
      }
      BatchCommitWriteStreamsResponse batchCommitWriteStreamsResponse =
          writeClient.batchCommitWriteStreams(batchCommitWriteStreamsRequest.build());

      if (!batchCommitWriteStreamsResponse.hasCommitTime()) {
        throw new BigQueryConnectorException(
            "DataSource writer failed to batch commit its BigQuery write-streams");
      }

      logger.info(
          "BigQuery DataSource writer has committed at time: {}",
          batchCommitWriteStreamsResponse.getCommitTime());
    }

    if (writingMode == WritingMode.APPEND_AT_LEAST_ONCE || writingMode == WritingMode.OVERWRITE) {
      Job queryJob =
          (writingMode == WritingMode.OVERWRITE)
              ? overwriteMode == PartitionOverwriteMode.STATIC
                  ? bigQueryClient.overwriteDestinationWithTemporary(
                      tableToWrite.getTableId(), destinationTableId)
                  : bigQueryClient.overwriteDestinationWithTemporaryDynamicPartitons(
                      tableToWrite.getTableId(), destinationTableId)
              : bigQueryClient.appendDestinationWithTemporary(
                  tableToWrite.getTableId(), destinationTableId);
      bigQueryClient.waitForJob(
          queryJob,
          writingMode == WritingMode.OVERWRITE
              ? JobOperation.OVERWRITE_TRANSACTION
              : JobOperation.APPEND_TRANSACTION);
      Preconditions.checkState(
          bigQueryClient.deleteTable(tableToWrite.getTableId()),
          new BigQueryConnectorException(
              String.format("Could not delete temporary table %s from BigQuery", tableToWrite)));
    }

    if (!streaming && !tableLabels.isEmpty()) {
      updateTableLabels(bigQueryClient.getTable(destinationTableId));
    }
    long currentTimeMillis = System.currentTimeMillis();
    SparkBigQueryConnectorMetricsUtils.postWriteSessionMetrics(
        currentTimeMillis,
        SparkBigQueryConfig.WriteMethod.DIRECT,
        bytesWritten,
        java.util.Optional.empty(),
        sparkContext);
  }

  private void updateTableLabels(TableInfo table) {
    bigQueryClient.update(table.toBuilder().setLabels(tableLabels).build());
  }

  /**
   * If not in WritingMode IGNORE_INPUTS, the BigQuery Storage Write API WriteClient is shut down.
   *
   * @see BigQueryWriteClient
   * @param messages the BigQueryWriterCommitMessage array returned by the BigQueryDataWriter's.
   */
  @Override
  public void abort(WriterCommitMessageContext[] messages) {
    logger.warn("BigQuery Data Source writer {} aborted", writeUUID);
    if (writingMode.equals(WritingMode.IGNORE_INPUTS)) return;

    // Deletes the preliminary table we wrote to (if it exists):
    if (tableToWrite.toDeleteOnAbort()) {
      bigQueryClient.deleteTable(tableToWrite.getTableId());
    }
  }

  @Override
  public void setTableInfo(TableInfo tableInfo) {
    this.tableInfo = Optional.fromNullable(tableInfo);
  }

  // Used for the getOrCreateTable output, to indicate if the table should be deleted on abort
  static class BigQueryTable {
    private final TableId tableId;
    private final boolean toDeleteOnAbort;

    public BigQueryTable(TableId tableId, boolean toDeleteOnAbort) {
      this.tableId = tableId;
      this.toDeleteOnAbort = toDeleteOnAbort;
    }

    public TableId getTableId() {
      return tableId;
    }

    public boolean toDeleteOnAbort() {
      return toDeleteOnAbort;
    }
  }
}
