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

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryClientFactory;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.cloud.bigquery.connector.common.BigQueryErrorCode;
import com.google.cloud.bigquery.connector.common.BigQueryTracerFactory;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.bigquery.connector.common.LazyInitializationSupplier;
import com.google.cloud.bigquery.connector.common.ReadSessionCreator;
import com.google.cloud.bigquery.connector.common.ReadSessionCreatorConfig;
import com.google.cloud.bigquery.connector.common.ReadSessionResponse;
import com.google.cloud.bigquery.storage.v1.DataFormat;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.bigquery.storage.v1.ReadStream;
import com.google.cloud.spark.bigquery.NestedSchemaPruning;
import com.google.cloud.spark.bigquery.ReadRowsResponseToInternalRowIteratorConverter;
import com.google.cloud.spark.bigquery.SchemaConverters;
import com.google.cloud.spark.bigquery.SchemaConvertersConfiguration;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import com.google.cloud.spark.bigquery.SparkBigQueryUtil;
import com.google.cloud.spark.bigquery.SparkFilterUtils;
import com.google.cloud.spark.bigquery.metrics.DataOrigin;
import com.google.cloud.spark.bigquery.metrics.SparkBigQueryReadSessionMetrics;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Streams;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.spark.sql.SQLContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BigQueryDataSourceReaderContext {

  private static final Logger logger =
      LoggerFactory.getLogger(BigQueryDataSourceReaderContext.class);

  private static StatisticsContext UNKNOWN_STATISTICS =
      new StatisticsContext() {

        @Override
        public OptionalLong sizeInBytes() {
          return OptionalLong.empty();
        }

        @Override
        public OptionalLong numRows() {
          return OptionalLong.empty();
        }
      };

  private final TableInfo table;
  private final TableId tableId;
  private final ReadSessionCreatorConfig readSessionCreatorConfig;
  private final BigQueryClient bigQueryClient;
  private final BigQueryClientFactory bigQueryReadClientFactory;
  private final BigQueryTracerFactory bigQueryTracerFactory;
  private final ReadSessionCreator readSessionCreator;
  private final SparkBigQueryConfig options;
  private final SQLContext sqlContext;
  private final SparkSession sparkSession;
  private final Optional<String> globalFilter;
  private final String applicationId;
  private final StructType fullSchema;
  private Optional<StructType> schema;
  private Optional<StructType> userProvidedSchema;
  private final Set<Filter> pushedFilters = new HashSet<>();
  private Filter[] allFilters = new Filter[] {};
  private Map<String, StructField> fields;
  private ImmutableList<String> selectedFields;
  private List<ArrowInputPartitionContext> plannedInputPartitionContexts;
  // Lazy loading using Supplier will ensure that createReadSession is called only once and
  // readSessionResponse is cached.
  // Purpose is to create read session either in estimateStatistics or planInputPartitionContexts,
  // whichever is called first.
  // In Spark 3.1 connector, "estimateStatistics" is called before
  // "planBatchInputPartitionContexts" or
  // "planInputPartitionContexts". We will use this to get table statistics in estimateStatistics.
  private LazyInitializationSupplier<ReadSessionResponse> readSessionResponse;
  private final ExecutorService asyncReadSessionExecutor = Executors.newSingleThreadExecutor();
  private boolean isBuilt = false;
  private final BigQueryClient.ReadTableOptions readTableOptions;

  public BigQueryDataSourceReaderContext(
      TableInfo table,
      BigQueryClient bigQueryClient,
      BigQueryClientFactory bigQueryReadClientFactory,
      BigQueryTracerFactory tracerFactory,
      ReadSessionCreatorConfig readSessionCreatorConfig,
      Optional<String> globalFilter,
      Optional<StructType> schema,
      String applicationId,
      SparkBigQueryConfig options,
      SQLContext sqlContext,
      SparkSession sparkSession,
      BigQueryClient.ReadTableOptions readTableOptions) {
    this.table = table;
    this.tableId = table.getTableId();
    this.readSessionCreatorConfig = readSessionCreatorConfig;
    this.bigQueryClient = bigQueryClient;
    this.bigQueryReadClientFactory = bigQueryReadClientFactory;
    this.bigQueryTracerFactory = tracerFactory;
    this.sparkSession = sparkSession;
    this.readTableOptions = readTableOptions;
    this.readSessionCreator =
        new ReadSessionCreator(readSessionCreatorConfig, bigQueryClient, bigQueryReadClientFactory);
    this.globalFilter = globalFilter;
    SchemaConverters sc = SchemaConverters.from(SchemaConvertersConfiguration.from(options));
    StructType convertedSchema = sc.toSpark(sc.getSchemaWithPseudoColumns(table));
    this.fullSchema = schema.orElse(convertedSchema);
    if (schema.isPresent()) {
      this.schema = schema;
      this.userProvidedSchema = schema;
    } else {
      this.schema = Optional.of(convertedSchema);
      this.userProvidedSchema = Optional.empty();
    }
    // We want to keep the key order
    this.fields = new LinkedHashMap<>();
    for (StructField field : convertedSchema.fields()) {
      fields.put(field.name(), field);
    }
    this.applicationId = applicationId;
    this.options = options;
    this.sqlContext = sqlContext;
    resetReadSessionResponse();
  }

  private void resetReadSessionResponse() {
    this.readSessionResponse = new LazyInitializationSupplier<>(this::createReadSession);
  }

  public StructType readSchema() {
    // TODO: rely on Java code
    return schema.orElseGet(
        () -> {
          SchemaConverters sc = SchemaConverters.from(SchemaConvertersConfiguration.from(options));
          return sc.toSpark(sc.getSchemaWithPseudoColumns(table));
        });
  }

  public boolean enableBatchRead() {
    return readSessionCreatorConfig.getReadDataFormat() == DataFormat.ARROW && !isEmptySchema();
  }

  public Stream<InputPartitionContext<InternalRow>> planInputPartitionContexts() {
    if (isEmptySchema()) {
      if (useOptimizedEmptyProjection()) {
        // create empty projection using BigQuery SQL COUNT(*)
        return createEmptyProjectionPartitions();
      }
      return createStorageEmptyProjectionPartitions();
    }

    ReadSession readSession = readSessionResponse.get().getReadSession();

    return readSession.getStreamsList().stream()
        .map(
            stream ->
                new BigQueryInputPartitionContext(
                    bigQueryReadClientFactory,
                    stream.getName(),
                    readSessionCreatorConfig.toReadRowsHelperOptions(),
                    createConverter(
                        selectedFields, readSessionResponse.get(), userProvidedSchema)));
  }

  private boolean useOptimizedEmptyProjection() {
    // Only use BigQuery SQL COUNT(*) when no raw user-supplied 'filter' option is present,
    // so raw filter expressions stay strictly on the Storage Read API row_restriction boundary.
    return isEmptySchema()
        && readSessionCreatorConfig.isOptimizedEmptyProjection()
        && !globalFilter.isPresent();
  }

  private Stream<InputPartitionContext<InternalRow>> createStorageEmptyProjectionPartitions() {
    logger.debug(
        "Not using optimized empty projection (optimizedEmptyProjection={}, hasGlobalFilter={})",
        readSessionCreatorConfig.isOptimizedEmptyProjection(),
        globalFilter.isPresent());
    ReadSession readSession = readSessionResponse.get().getReadSession();
    return readSession.getStreamsList().stream()
        .map(
            stream ->
                new BigQueryInputPartitionContext(
                    bigQueryReadClientFactory,
                    stream.getName(),
                    readSessionCreatorConfig.toReadRowsHelperOptions(),
                    ReadRowsResponseToInternalRowIteratorConverter.emptyProjection()));
  }

  public Optional<String> getCombinedFilter() {
    return BigQueryUtil.emptyIfNeeded(
        SparkFilterUtils.getCompiledFilter(
            readSessionCreatorConfig.getPushAllFilters(),
            readSessionCreatorConfig.getReadDataFormat(),
            globalFilter,
            pushedFilters.toArray(new Filter[0])));
  }

  private Optional<String> getCompiledPushedFilters() {
    return BigQueryUtil.emptyIfNeeded(
        SparkFilterUtils.getCompiledFilter(
            readSessionCreatorConfig.getPushAllFilters(),
            readSessionCreatorConfig.getReadDataFormat(),
            Optional.empty(),
            pushedFilters.toArray(new Filter[0])));
  }

  public DataOrigin getDataOrigin() {
    if (BigQueryUtil.isBigLakeManagedTable(table)
        || table.getDefinition().getType() == TableDefinition.Type.EXTERNAL) {
      return DataOrigin.BIGLAKE;
    } else if (table.getDefinition().getType() == TableDefinition.Type.MATERIALIZED_VIEW
        || table.getDefinition().getType() == TableDefinition.Type.VIEW) {
      return DataOrigin.VIEW;
    } else if (readTableOptions.query().isPresent()) {
      return DataOrigin.QUERY;
    } else {
      return DataOrigin.TABLE;
    }
  }

  public Stream<InputPartitionContext<ColumnarBatch>> planBatchInputPartitionContexts() {
    if (!enableBatchRead()) {
      throw new IllegalStateException("Batch reads should not be enabled");
    }

    ReadSession readSession = readSessionResponse.get().getReadSession();
    long currentTimeMillis = System.currentTimeMillis();
    SparkBigQueryReadSessionMetrics sparkBigQueryReadSessionMetrics =
        SparkBigQueryReadSessionMetrics.from(
            sparkSession,
            readSession,
            currentTimeMillis,
            readSessionCreatorConfig.getReadDataFormat(),
            getDataOrigin(),
            readSession.getStreamsCount());

    sparkSession.sparkContext().addSparkListener(sparkBigQueryReadSessionMetrics);

    ImmutableList<String> tempSelectedFields = selectedFields;
    if (tempSelectedFields.isEmpty()) {
      // means select *
      Schema tableSchema =
          SchemaConverters.from(SchemaConvertersConfiguration.from(options))
              .getSchemaWithPseudoColumns(readSessionResponse.get().getReadTableInfo());
      tempSelectedFields =
          tableSchema.getFields().stream()
              .map(Field::getName)
              .collect(ImmutableList.toImmutableList());
    }

    ImmutableList<String> partitionSelectedFields = tempSelectedFields;
    Optional<StructType> arrowSchema = Optional.of(userProvidedSchema.orElse(readSchema()));
    plannedInputPartitionContexts =
        Streams.stream(
                Iterables.partition(
                    readSession.getStreamsList(), readSessionCreatorConfig.streamsPerPartition()))
            .map(
                streams ->
                    new ArrowInputPartitionContext(
                        bigQueryReadClientFactory,
                        bigQueryTracerFactory,
                        streams.stream()
                            .map(ReadStream::getName)
                            // This formulation is used to guarantee a serializable list.
                            .collect(Collectors.toCollection(ArrayList::new)),
                        readSessionCreatorConfig.toReadRowsHelperOptions(),
                        partitionSelectedFields,
                        readSessionResponse.get(),
                        arrowSchema,
                        sparkBigQueryReadSessionMetrics,
                        readSessionCreatorConfig.getResponseCompressionCodec(),
                        readSessionCreatorConfig.getEnableArrowTimestampRebase()))
            .collect(Collectors.toList());
    return plannedInputPartitionContexts.stream()
        .map(ctx -> (InputPartitionContext<ColumnarBatch>) ctx);
  }

  private boolean isEmptySchema() {
    return schema.map(StructType::isEmpty).orElse(false);
  }

  private ReadRowsResponseToInternalRowIteratorConverter createConverter(
      ImmutableList<String> selectedFields,
      ReadSessionResponse readSessionResponse,
      Optional<StructType> userProvidedSchema) {
    ReadRowsResponseToInternalRowIteratorConverter converter;
    DataFormat format = readSessionCreatorConfig.getReadDataFormat();
    if (format == DataFormat.AVRO) {
      Schema schema =
          SchemaConverters.from(SchemaConvertersConfiguration.from(options))
              .getSchemaWithPseudoColumns(readSessionResponse.getReadTableInfo());
      if (selectedFields.isEmpty()) {
        // means select *
        selectedFields =
            schema.getFields().stream()
                .map(Field::getName)
                .collect(ImmutableList.toImmutableList());
      } else {
        // Prune the BigQuery schema (including nested struct sub-fields) to match the pruned schema
        // BigQuery returns on the wire. selectedFields (top-level names) is still used as the
        // AVRO converter's column order; the nested pruning is driven by readSchema(). b/534631726.
        Set<String> selectedFieldPaths =
            ImmutableSet.copyOf(
                this.schema
                    .map(
                        prunedSchema ->
                            NestedSchemaPruning.toSelectedFieldPaths(fullSchema, prunedSchema))
                    .orElse(selectedFields));
        schema = NestedSchemaPruning.pruneBigQuerySchema(schema, selectedFieldPaths);
      }
      return ReadRowsResponseToInternalRowIteratorConverter.avro(
          schema,
          selectedFields,
          readSessionResponse.getReadSession().getAvroSchema().getSchema(),
          userProvidedSchema,
          /* bigQueryStorageReadRowTracer */ Optional.empty(),
          SchemaConvertersConfiguration.from(options),
          readSessionCreatorConfig.getResponseCompressionCodec());
    }
    throw new IllegalArgumentException(
        "No known converted for " + readSessionCreatorConfig.getReadDataFormat());
  }

  private ReadSessionResponse createReadSession() {
    selectedFields =
        schema
            .map(requiredSchema -> ImmutableList.copyOf(requiredSchema.fieldNames()))
            .orElse(ImmutableList.copyOf(fields.keySet()));
    // Top-level names (above) are used by the Arrow/AVRO readers. The read session keeps unchanged
    // structs as top-level selections and uses dotted paths (e.g. "repository.url") only for
    // structs Spark actually pruned. This makes BigQuery return the schema reported by
    // readSchema().
    // For empty projections (e.g. COUNT(*) with optimizedEmptyProjection=false or a raw filter
    // option), select a single minimal non-policy-tagged column so Storage Read API does not scan
    // every column of a wide table just to count rows.
    // See NestedSchemaPruning and b/534631726.
    ImmutableList<String> readSessionSelectedFields =
        isEmptySchema()
            ? BigQueryUtil.selectMinimalColumnForEmptyProjection(table)
            : schema
                .map(
                    effectiveSchema ->
                        NestedSchemaPruning.toSelectedFieldPaths(fullSchema, effectiveSchema))
                .orElse(selectedFields);
    Optional<String> filter = getCombinedFilter();
    ReadSessionResponse response =
        readSessionCreator.create(tableId, readSessionSelectedFields, filter);
    logger.info(
        "Got read session for {}: {} for application id: {}",
        tableId.toString(),
        response.getReadSession().getName(),
        applicationId);
    return response;
  }

  Stream<InputPartitionContext<InternalRow>> createEmptyProjectionPartitions() {
    if (globalFilter.isPresent()) {
      throw new IllegalStateException(
          "Optimized empty projection SQL path must not be used with a raw filter option");
    }
    readSessionCreator.isInputTableAView(table);
    Optional<String> filter = getCompiledPushedFilters();
    long rowCount;
    try {
      rowCount =
          bigQueryClient.calculateTableSize(
              table,
              filter,
              readSessionCreatorConfig.getSnapshotTimeMillis(),
              options.isUseMetadataStaleRowCountIfPossible());
    } catch (RuntimeException e) {
      if (BigQueryUtil.isAccessDenied(e)) {
        throw new BigQueryConnectorException(
            BigQueryErrorCode.BIGQUERY_FAILED_TO_EXECUTE_QUERY,
            String.format(
                "Access denied while running the query job used by the optimized empty"
                    + " projection (e.g. count()) on table %s. This optimization requires the"
                    + " bigquery.jobs.create permission in project %s. Either grant this"
                    + " permission, set the useMetadataStaleRowCountIfPossible option to true"
                    + " to use the possibly stale row count from the table metadata (only"
                    + " applies to native tables read without filters or snapshotTimeMillis),"
                    + " or set the optimizedEmptyProjection option to false to read the rows"
                    + " through the BigQuery Storage Read API instead.",
                getFullTableName(), bigQueryClient.getProjectId()),
            e);
      }
      throw e;
    }
    logger.info("Used optimized BQ count(*) path. Count: " + rowCount);
    int partitionsCount = readSessionCreatorConfig.getDefaultParallelism();
    long partitionSize = rowCount / partitionsCount;
    InputPartitionContext<InternalRow>[] partitions =
        IntStream.range(0, partitionsCount)
            .mapToObj(ignored -> new EmptyProjectionInputPartitionContext(partitionSize))
            .toArray(EmptyProjectionInputPartitionContext[]::new);
    long firstPartitionSize = partitionSize + rowCount % partitionsCount;
    partitions[0] = new EmptyProjectionInputPartitionContext(firstPartitionSize);
    return Stream.of(partitions);
  }

  public Filter[] pushFilters(Filter[] filters) {
    List<Filter> handledFilters = new ArrayList<>();
    List<Filter> unhandledFilters = new ArrayList<>();
    for (Filter filter : filters) {
      if (SparkFilterUtils.isTopLevelFieldHandled(
          readSessionCreatorConfig.getPushAllFilters(),
          filter,
          readSessionCreatorConfig.getReadDataFormat(),
          fields)) {
        handledFilters.add(filter);
      } else {
        unhandledFilters.add(filter);
      }
    }

    allFilters = filters;
    pushedFilters.addAll(handledFilters);
    return unhandledFilters.stream().toArray(Filter[]::new);
  }

  public Filter[] pushedFilters() {
    return pushedFilters.toArray(new Filter[0]);
  }

  public Filter[] getAllFilters() {
    return allFilters;
  }

  /**
   * Re-creates the read session and re-computes partitions for dynamic partition pruning
   *
   * @param filters dynamic partition pruning filters
   * @return new planned partitions if dynamic partition pruning goes through, else returns empty
   *     option.
   */
  public Optional<List<ArrowInputPartitionContext>> filter(Filter[] filters) {
    logger.info(String.format("Use Dynamic Partition Pruning runtime filters: %s", filters));
    if (plannedInputPartitionContexts == null) {
      logger.error("Should have planned partitions.");
      return Optional.empty();
    }

    ImmutableList<Filter> newFilters =
        SparkBigQueryUtil.extractPartitionAndClusteringFilters(
            table, ImmutableList.copyOf(filters));
    if (newFilters.isEmpty()) {
      // no partitioning and no clustering, this is probably a dimension table.
      // It means the filter combined filter won't change, so no need to create another read session
      // we are done here.
      logger.info(
          "Could not find filters for partition of clustering field for table {}, aborting DPP"
              + " filter",
          BigQueryUtil.friendlyTableName(tableId));
      return Optional.empty();
    }
    pushedFilters.addAll(newFilters);
    Optional<String> combinedFilter = getCombinedFilter();
    if (!BigQueryUtil.filterLengthInLimit(combinedFilter)) {
      logger.warn(
          "New filter for Dynamic Partition Pruning is too large, skipping partition pruning");
      return Optional.empty();
    }

    // Copies previous planned input partition contexts.
    List<ArrowInputPartitionContext> previousInputPartitionContexts = plannedInputPartitionContexts;
    resetReadSessionResponse();
    // Creates a new read session, this creates a new plannedInputPartitionContexts.
    planBatchInputPartitionContexts();

    if (plannedInputPartitionContexts.size() > previousInputPartitionContexts.size()) {
      logger.warn(
          String.format(
              "New partitions should not be more than originally planned. Previously had %d"
                  + " streams, now has %d.",
              previousInputPartitionContexts.size(), plannedInputPartitionContexts.size()));
      return Optional.of(plannedInputPartitionContexts);
    }
    logger.info(
        String.format(
            "Use Dynamic Partition Pruning, originally planned %d, adjust to %d partitions",
            previousInputPartitionContexts.size(), plannedInputPartitionContexts.size()));
    return Optional.of(plannedInputPartitionContexts);
  }

  public void pruneColumns(StructType requiredSchema) {
    // requiredSchema may be nested (struct) column pruned by Spark (notably Spark 3.5+).
    // Honor it so readSchema() matches exactly what BigQuery returns on the wire; otherwise
    // Spark 3.5's stricter DataSourceV2 output validation throws a schema-resolution error
    // (b/534631726). ARRAY<STRUCT>/MAP fields are kept whole (see NestedSchemaPruning); Spark
    // projects those in-engine.
    this.schema =
        this.schema.map(
            prevSchema ->
                NestedSchemaPruning.computeEffectiveReadSchema(prevSchema, requiredSchema));
    this.userProvidedSchema =
        this.userProvidedSchema.map(
            prevSchema ->
                NestedSchemaPruning.computeEffectiveReadSchema(prevSchema, requiredSchema));
  }

  public StatisticsContext estimateStatistics() {
    boolean isBigLakeManagedTable = BigQueryUtil.isBigLakeManagedTable(table);
    if (BigQueryUtil.isBigQueryNativeTable(table)) {
      // Create StatisticsContext with information from read session response.
      final long tableSizeInBytes;
      final long numRowsInTable;
      if (isBuilt) {
        tableSizeInBytes =
            readSessionResponse.get().getReadSession().getEstimatedTotalBytesScanned();
        numRowsInTable = readSessionResponse.get().getReadSession().getEstimatedRowCount();
      } else {
        // If the scan is not built, filters & projections are not yet pushed. Use the fast path.
        tableSizeInBytes = table.getNumBytes();
        numRowsInTable = table.getNumRows().longValue();
      }

      StatisticsContext tableStatisticsContext =
          new StatisticsContext() {
            @Override
            public OptionalLong sizeInBytes() {
              return OptionalLong.of(tableSizeInBytes);
            }

            @Override
            public OptionalLong numRows() {
              return OptionalLong.of(numRowsInTable);
            }
          };

      return tableStatisticsContext;
    } else if (table.getDefinition().getType() == TableDefinition.Type.EXTERNAL
        || isBigLakeManagedTable) {
      ReadSession readSession = readSessionResponse.get().getReadSession();
      // Physical file size for BigLake tables is the size of the files post file pruning and
      // includes all fields.
      final long tablePhysicalSizeInBytes = readSession.getEstimatedTotalPhysicalFileSize();
      final long tableRowCount = readSession.getEstimatedRowCount();
      final long originalRowSize = getRowSize(fields.values());
      final long projectedRowSize =
          schema.map(schema -> getRowSize(Arrays.asList(schema.fields()))).orElse(originalRowSize);
      final long tableProjectedSizeInBytes =
          (tablePhysicalSizeInBytes * projectedRowSize) / originalRowSize;
      final OptionalLong sizeInBytes =
          (tableProjectedSizeInBytes == 0)
              ? OptionalLong.empty()
              : OptionalLong.of(tableProjectedSizeInBytes);

      StatisticsContext tableStatisticsContext =
          new StatisticsContext() {
            @Override
            public OptionalLong sizeInBytes() {
              return sizeInBytes;
            }

            @Override
            public OptionalLong numRows() {
              // Number of rows are only available for BigLake Managed tables.
              return isBigLakeManagedTable ? OptionalLong.of(tableRowCount) : OptionalLong.empty();
            }
          };
      return tableStatisticsContext;
    } else {
      return UNKNOWN_STATISTICS;
    }
  }

  public String getTableName() {
    return tableId.getTable();
  }

  public String getFullTableName() {
    return BigQueryUtil.friendlyTableName(tableId);
  }

  public TableId getTableId() {
    return tableId;
  }

  public TableInfo getTableInfo() {
    return this.table;
  }

  /**
   * Returns the pre-pruning table row count from BigQuery table metadata ({@link
   * TableInfo#getNumRows()} plus any {@link StandardTableDefinition.StreamingBuffer} row estimate),
   * including materialized {@code query} option temp tables. Returns empty for views, materialized
   * views, external tables, {@code snapshotTimeMillis} time-travel reads, and zero or unknown
   * counts.
   */
  public OptionalLong getNumRowsBeforePruning() {
    if (readSessionCreatorConfig.getSnapshotTimeMillis().isPresent()) {
      return OptionalLong.empty();
    }
    TableDefinition definition = table.getDefinition();
    TableDefinition.Type type = definition.getType();
    if (type != TableDefinition.Type.TABLE && type != TableDefinition.Type.SNAPSHOT) {
      return OptionalLong.empty();
    }
    BigInteger numRows = table.getNumRows();
    BigInteger total = numRows != null ? numRows : BigInteger.ZERO;
    if (definition instanceof StandardTableDefinition) {
      StandardTableDefinition.StreamingBuffer buffer =
          ((StandardTableDefinition) definition).getStreamingBuffer();
      if (buffer != null && buffer.getEstimatedRows() != null && buffer.getEstimatedRows() > 0) {
        total = total.add(BigInteger.valueOf(buffer.getEstimatedRows()));
      } else if (numRows == null) {
        return OptionalLong.empty();
      }
    } else if (numRows == null) {
      return OptionalLong.empty();
    }
    if (total.signum() <= 0 || total.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
      return OptionalLong.empty();
    }
    return OptionalLong.of(total.longValue());
  }

  public void build() {
    // Supplier provided by Suppliers.memoize is thread-safe
    asyncReadSessionExecutor.submit(() -> readSessionResponse.get());
    asyncReadSessionExecutor.shutdown();
    isBuilt = true;
  }

  /**
   * This logic is taken from Spark's {@link
   * org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils ::getSizePerRow }
   */
  private long getRowSize(Collection<StructField> fields) {
    // There should be some overhead in Row object, the size should not be zero when there are
    // no columns, this helps to prevent divide-by-zero error.
    return 8
        + fields.stream()
            .map(structField -> (long) structField.dataType().defaultSize())
            .reduce(0L, Long::sum);
  }

  public String getReadSessionId() {
    if (readSessionResponse.isInitialized()) {
      return readSessionResponse.get().getReadSession().getName();
    }
    return "N/A";
  }
}
