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
package com.google.cloud.bigquery.connector.common;

import static com.google.cloud.bigquery.connector.common.BigQueryUtil.getPartitionFields;
import static com.google.cloud.bigquery.connector.common.BigQueryUtil.getQueryForRangePartitionedTable;
import static com.google.cloud.bigquery.connector.common.BigQueryUtil.getQueryForTimePartitionedTable;
import static com.google.cloud.bigquery.connector.common.BigQueryUtil.isBigQueryNativeTable;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.bigquery.Bigquery;
import com.google.auth.http.HttpCredentialsAdapter;
import com.google.cloud.RetryOption;
import com.google.cloud.TransportOptions;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Clustering;
import com.google.cloud.bigquery.Dataset;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.EncryptionConfiguration;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobConfiguration;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatistics;
import com.google.cloud.bigquery.LoadJobConfiguration;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryJobConfiguration.Priority;
import com.google.cloud.bigquery.RangePartitioning;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.http.BaseHttpServiceException;
import com.google.cloud.http.HttpTransportOptions;
import com.google.common.base.Preconditions;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.UncheckedExecutionException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.bp.Duration;

// holds caches and mappings
// presto converts the dataset and table names to lower case, while BigQuery is case sensitive
// the mappings here keep the mappings
public class BigQueryClient {
  private static final Logger log = LoggerFactory.getLogger(BigQueryClient.class);

  private static final List<Runnable> CLEANUP_JOBS = new ArrayList<>();

  private static final int DESTINATION_TABLE_CACHE_MAX_SIZE = 1000;

  /*
   * Materialized query results, shared by the clients of the JVM. The key includes the caller
   * identity, so a client never reuses a table materialized with other credentials, and every
   * client applies its own cacheExpirationTimeInMinutes to the entries it reads.
   */
  private static final Cache<DestinationTableCacheKey, CachedEntry<TableInfo>>
      DESTINATION_TABLE_CACHE =
          CacheBuilder.newBuilder().maximumSize(DESTINATION_TABLE_CACHE_MAX_SIZE).build();

  private final BigQuery bigQuery;
  // The rest client is generated directly from the API, and therefore returns more metadata than
  // the
  // google-cloud-bigquery client above,
  private final Bigquery bigqueryRestClient;
  private final Cache<DestinationTableCacheKey, CachedEntry<TableInfo>> destinationTableCache;
  private final Ticker ticker;
  private final Optional<BigQueryCallerIdentity> callerIdentity;
  private final int cacheExpirationTimeInMinutes;
  private final Optional<String> materializationProject;
  private final Optional<String> materializationDataset;
  private final JobConfigurationFactory jobConfigurationFactory;
  private final Optional<BigQueryJobCompletionListener> jobCompletionListener;
  private final long bigQueryJobTimeoutInMinutes;

  /**
   * @deprecated Use {@link #BigQueryClient(BigQuery, Optional, Optional, Map, Priority, Optional,
   *     long, Optional, int)}. The given cache is ignored, and materialized query results are not
   *     cached, as this constructor does not know which principal the client authenticates as.
   */
  @Deprecated
  public BigQueryClient(
      BigQuery bigQuery,
      Optional<String> materializationProject,
      Optional<String> materializationDataset,
      Cache<String, TableInfo> destinationTableCache,
      Map<String, String> labels,
      Priority queryJobPriority,
      Optional<BigQueryJobCompletionListener> jobCompletionListener,
      long bigQueryJobTimeoutInMinutes) {
    this(
        bigQuery,
        materializationProject,
        materializationDataset,
        labels,
        queryJobPriority,
        jobCompletionListener,
        bigQueryJobTimeoutInMinutes,
        Optional.empty(),
        0);
  }

  /**
   * @param callerIdentity the identity of the principal the client authenticates as, see {@link
   *     BigQueryCredentialsSupplier#getCallerIdentity()}. Materialized query results are only
   *     cached and reused when it is present.
   * @param cacheExpirationTimeInMinutes how long a materialized query result can be reused, 0
   *     disables the cache
   */
  public BigQueryClient(
      BigQuery bigQuery,
      Optional<String> materializationProject,
      Optional<String> materializationDataset,
      Map<String, String> labels,
      Priority queryJobPriority,
      Optional<BigQueryJobCompletionListener> jobCompletionListener,
      long bigQueryJobTimeoutInMinutes,
      Optional<BigQueryCallerIdentity> callerIdentity,
      int cacheExpirationTimeInMinutes) {
    this(
        bigQuery,
        materializationProject,
        materializationDataset,
        labels,
        queryJobPriority,
        jobCompletionListener,
        bigQueryJobTimeoutInMinutes,
        callerIdentity,
        cacheExpirationTimeInMinutes,
        DESTINATION_TABLE_CACHE,
        Ticker.systemTicker());
  }

  // VisibleForTesting
  BigQueryClient(
      BigQuery bigQuery,
      Optional<String> materializationProject,
      Optional<String> materializationDataset,
      Map<String, String> labels,
      Priority queryJobPriority,
      Optional<BigQueryJobCompletionListener> jobCompletionListener,
      long bigQueryJobTimeoutInMinutes,
      Optional<BigQueryCallerIdentity> callerIdentity,
      int cacheExpirationTimeInMinutes,
      Cache<DestinationTableCacheKey, CachedEntry<TableInfo>> destinationTableCache,
      Ticker ticker) {
    this.bigQuery = bigQuery;
    this.bigqueryRestClient = createRestClient(bigQuery);
    this.materializationProject = materializationProject;
    this.materializationDataset = materializationDataset;
    this.destinationTableCache = destinationTableCache;
    this.ticker = ticker;
    this.callerIdentity = Preconditions.checkNotNull(callerIdentity, "callerIdentity");
    this.cacheExpirationTimeInMinutes = cacheExpirationTimeInMinutes;
    this.jobConfigurationFactory = new JobConfigurationFactory(labels, queryJobPriority);
    this.jobCompletionListener = jobCompletionListener;
    this.bigQueryJobTimeoutInMinutes = bigQueryJobTimeoutInMinutes;
  }

  static Bigquery createRestClient(BigQuery bigQuery) {
    // Initialize client that will be used to send requests. This client only needs to be created
    // once, and can be reused for multiple requests
    HttpCredentialsAdapter httpCredentialsAdapter =
        new HttpCredentialsAdapter(bigQuery.getOptions().getCredentials());
    Bigquery.Builder client =
        new Bigquery.Builder(
                createRestTransport(bigQuery.getOptions()),
                GsonFactory.getDefaultInstance(),
                httpRequest -> {
                  httpCredentialsAdapter.initialize(httpRequest);
                  httpRequest.setThrowExceptionOnExecuteError(false);
                })
            .setApplicationName(bigQuery.getOptions().getUserAgent());
    return client.build();
  }

  /**
   * Returns the HTTP transport of the BigQuery client, so that the REST client shares its proxy
   * settings and validates TLS against the JVM default truststore.
   */
  static HttpTransport createRestTransport(BigQueryOptions options) {
    TransportOptions transportOptions = options.getTransportOptions();
    if (transportOptions instanceof HttpTransportOptions) {
      return ((HttpTransportOptions) transportOptions).getHttpTransportFactory().create();
    }
    return new NetHttpTransport();
  }

  public static synchronized void runCleanupJobs() {
    log.info("Running cleanup jobs. Jobs count is " + CLEANUP_JOBS.size());
    for (Runnable job : CLEANUP_JOBS) {
      try {
        job.run();
      } catch (Exception e) {
        log.warn(
            "Caught exception while running cleanup job. Continue to run the rest of the jobs", e);
      }
    }
    log.info("Clearing the cleanup jobs list");
    CLEANUP_JOBS.clear();
    log.info("Finished to run cleanup jobs.");
  }

  /**
   * Waits for a BigQuery Job to complete: this is a blocking function.
   *
   * @param job The {@code Job} to keep track of.
   */
  public JobInfo waitForJob(Job job, JobOperation operation) {
    try {
      Job completedJob =
          job.waitFor(
              RetryOption.initialRetryDelay(Duration.ofSeconds(1)),
              RetryOption.totalTimeout(Duration.ofMinutes(bigQueryJobTimeoutInMinutes)));
      if (completedJob == null || completedJob.getStatus().getError() != null) {
        throw new UncheckedIOException(
            new IOException(
                completedJob != null ? completedJob.getStatus().getError().toString() : null));
      }
      if (!completedJob.isDone()) {
        completedJob.cancel();
        throw new IllegalStateException(
            String.format("Job aborted due to timeout  : %s minutes", bigQueryJobTimeoutInMinutes));
      }
      logJobTelemetry(completedJob, operation);
      jobCompletionListener.ifPresent(jcl -> jcl.accept(completedJob));
      return completedJob;
    } catch (InterruptedException e) {
      throw new RuntimeException(
          "Could not copy table from temporary sink to destination table.", e);
    }
  }

  // return empty if no filters are used
  private static Optional<String> createWhereClause(String[] filters) {
    if (filters.length == 0) {
      return Optional.empty();
    }
    return Optional.of(Stream.of(filters).collect(Collectors.joining(") AND (", "(", ")")));
  }

  public TableInfo getTable(TableId tableId) {
    return bigQuery.getTable(tableId);
  }

  /**
   * Checks whether the requested table exists in BigQuery.
   *
   * @param tableId The TableId of the requested table in BigQuery
   * @return True if the requested table exists in BigQuery, false otherwise.
   */
  public boolean tableExists(TableId tableId) {
    return getTable(tableId) != null;
  }

  /**
   * Creates an empty table in BigQuery.
   *
   * @param tableId The TableId of the table to be created.
   * @param schema The Schema of the table to be created.
   * @return The {@code Table} object representing the table that was created.
   *     <p>public TableInfo createTable(TableId tableId, Schema schema) { return
   *     createTable(tableId, schema, Optional.empty()); }
   */

  /**
   * Creates an empty table in BigQuery.
   *
   * @param tableId The TableId of the table to be created.
   * @param schema The Schema of the table to be created.
   * @param options Allows configuring the created table
   * @return The {@code Table} object representing the table that was created.
   */
  public TableInfo createTable(TableId tableId, Schema schema, CreateTableOptions options) {

    StandardTableDefinition.Builder tableDefinition =
        StandardTableDefinition.newBuilder().setSchema(schema);

    options
        .getClusteredFields()
        .ifPresent(
            clusteredFields ->
                tableDefinition.setClustering(
                    Clustering.newBuilder().setFields(clusteredFields).build()));

    TableInfo.Builder tableInfo = TableInfo.newBuilder(tableId, tableDefinition.build());
    options
        .getKmsKeyName()
        .ifPresent(
            keyName ->
                tableInfo.setEncryptionConfiguration(
                    EncryptionConfiguration.newBuilder().setKmsKeyName(keyName).build()));
    if (!options.getBigQueryTableLabels().isEmpty()) {
      tableInfo.setLabels(options.getBigQueryTableLabels());
    }
    return bigQuery.create(tableInfo.build());
  }

  /**
   * Creates a temporary table with a job to cleanup after application end, and the same location as
   * the destination table; the temporary table will have the same name as the destination table,
   * with the current time in milliseconds appended to it; useful for holding temporary data in
   * order to overwrite the destination table.
   *
   * @param destinationTableId The TableId of the eventual destination for the data going into the
   *     temporary table.
   * @param schema The Schema of the destination / temporary table.
   * @return The {@code Table} object representing the created temporary table.
   */
  public TableInfo createTempTable(TableId destinationTableId, Schema schema) {
    TableId tempTableId = createTempTableId(destinationTableId);
    TableInfo tableInfo =
        TableInfo.newBuilder(tempTableId, StandardTableDefinition.of(schema)).build();
    TableInfo tempTable = bigQuery.create(tableInfo);
    CLEANUP_JOBS.add(() -> deleteTable(tempTable.getTableId()));
    return tempTable;
  }

  /**
   * Validates the destination table's schema and partitioning/clustering layout against the
   * requested options, then creates an unpartitioned temporary staging table with the given schema.
   */
  public TableInfo createTempTableAfterValidatingDestination(
      Schema schema, DestinationValidationOptions options) throws IllegalArgumentException {
    TableInfo destinationTable = getTable(options.getTableId());
    Preconditions.checkArgument(
        destinationTable != null,
        "Dynamic overwrite destination table %s no longer exists",
        fullTableName(options.getTableId()));
    validateDestinationSchema(
        destinationTable, schema, options.getEnableModeCheckForSchemaFields());
    validateDestinationTableLayout(destinationTable, options);
    return createTempTable(destinationTable.getTableId(), schema);
  }

  private void validateDestinationSchema(
      TableInfo destinationTable, Schema schema, boolean enableModeCheckForSchemaFields)
      throws IllegalArgumentException {
    Schema tableSchema = destinationTable.getDefinition().getSchema();
    ComparisonResult schemaWritableResult =
        BigQueryUtil.schemaWritable(
            schema, // sourceSchema
            tableSchema, // destinationSchema
            false, // regardFieldOrder
            enableModeCheckForSchemaFields);
    Preconditions.checkArgument(
        schemaWritableResult.valuesAreEqual(),
        new BigQueryConnectorException.InvalidSchemaException(
            "Destination table's schema is not compatible with dataframe's schema. "
                + schemaWritableResult.makeMessage()));
  }

  static StandardTableDefinition validateDestinationTableLayout(
      TableInfo destinationTable, DestinationValidationOptions requestedOptions) {
    StandardTableDefinition standardDefinition = getDynamicOverwriteDefinition(destinationTable);

    Optional<String> requestedPartitionField = requestedOptions.getPartitionField();
    Optional<RangePartitioning.Range> requestedPartitionRange =
        requestedOptions.getPartitionRange();
    boolean hasTimeSpecificOptions =
        requestedOptions.getPartitionType().isPresent()
            || requestedOptions.getPartitionExpirationMs().isPresent();
    if (requestedPartitionRange.isPresent()) {
      if (hasTimeSpecificOptions) {
        log.warn(
            "Ignoring time partitioning options (partitionType/partitionExpirationMs) because "
                + "range partitioning options are configured");
      }
      validateRangePartitioning(
          standardDefinition, requestedPartitionField, requestedPartitionRange.get());
    } else if (requestedPartitionField.isPresent() || hasTimeSpecificOptions) {
      validateTimePartitioning(standardDefinition, requestedOptions);
    }

    validatePartitionRequireFilter(destinationTable, standardDefinition, requestedOptions);
    validateClustering(standardDefinition, requestedOptions);
    return standardDefinition;
  }

  private static void validateRangePartitioning(
      StandardTableDefinition destinationDefinition,
      Optional<String> requestedPartitionField,
      RangePartitioning.Range requestedPartitionRange) {
    RangePartitioning destinationRangePartitioning = destinationDefinition.getRangePartitioning();
    checkLayoutOption(destinationRangePartitioning != null, "partitioning", "range", "time");
    String requestedField = requestedPartitionField.orElse(null);
    checkLayoutOption(
        identifiersEqual(requestedField, destinationRangePartitioning.getField()),
        "partitionField",
        requestedField,
        destinationRangePartitioning.getField());
    checkLayoutOption(
        Objects.equals(requestedPartitionRange, destinationRangePartitioning.getRange()),
        "partitionRange",
        requestedPartitionRange,
        destinationRangePartitioning.getRange());
  }

  private static void validateTimePartitioning(
      StandardTableDefinition destinationDefinition,
      DestinationValidationOptions requestedOptions) {
    TimePartitioning destinationTimePartitioning = destinationDefinition.getTimePartitioning();
    checkLayoutOption(destinationTimePartitioning != null, "partitioning", "time", "range");

    Optional<String> requestedPartitionField = requestedOptions.getPartitionField();
    if (requestedPartitionField.isPresent() || requestedOptions.getPartitionType().isPresent()) {
      String requestedField = requestedPartitionField.orElse(null);
      checkLayoutOption(
          identifiersEqual(requestedField, destinationTimePartitioning.getField()),
          "partitionField",
          requestedField,
          destinationTimePartitioning.getField());

      TimePartitioning.Type requestedPartitionType = requestedOptions.getPartitionTypeOrDefault();
      checkLayoutOption(
          requestedPartitionType == destinationTimePartitioning.getType(),
          "partitionType",
          requestedPartitionType,
          destinationTimePartitioning.getType());
    }

    requestedOptions
        .getPartitionExpirationMs()
        .ifPresent(
            expirationMs ->
                checkLayoutOption(
                    Objects.equals(expirationMs, destinationTimePartitioning.getExpirationMs()),
                    "partitionExpirationMs",
                    expirationMs,
                    destinationTimePartitioning.getExpirationMs()));
  }

  private static void validatePartitionRequireFilter(
      TableInfo destinationTable,
      StandardTableDefinition destinationDefinition,
      DestinationValidationOptions requestedOptions) {
    requestedOptions
        .getPartitionRequireFilter()
        .ifPresent(
            requirePartitionFilter -> {
              Boolean destinationRequirePartitionFilter =
                  destinationTable.getRequirePartitionFilter();
              if (destinationRequirePartitionFilter == null
                  && destinationDefinition.getTimePartitioning() != null) {
                destinationRequirePartitionFilter =
                    destinationDefinition.getTimePartitioning().getRequirePartitionFilter();
              }
              boolean existingRequirePartitionFilter =
                  Boolean.TRUE.equals(destinationRequirePartitionFilter);
              if (requirePartitionFilter != existingRequirePartitionFilter) {
                log.warn(
                    "Requested partitionRequireFilter={} does not match existing destination table "
                        + "{} (partitionRequireFilter={}); leaving existing table setting "
                        + "unchanged",
                    requirePartitionFilter,
                    fullTableName(destinationTable.getTableId()),
                    existingRequirePartitionFilter);
              }
            });
  }

  private static void validateClustering(
      StandardTableDefinition destinationDefinition,
      DestinationValidationOptions requestedOptions) {
    requestedOptions
        .getClusteredFields()
        .ifPresent(
            clusteredFields -> {
              Clustering destinationClustering = destinationDefinition.getClustering();
              List<String> destinationClusteredFields =
                  destinationClustering == null || destinationClustering.getFields() == null
                      ? Collections.emptyList()
                      : destinationClustering.getFields();
              checkLayoutOption(
                  identifierListsEqual(clusteredFields, destinationClusteredFields),
                  "clusteredFields",
                  clusteredFields,
                  destinationClusteredFields);
            });
  }

  private static boolean identifiersEqual(String first, String second) {
    return first == null ? second == null : second != null && first.equalsIgnoreCase(second);
  }

  private static boolean identifierListsEqual(List<String> first, List<String> second) {
    if (first.size() != second.size()) {
      return false;
    }
    for (int index = 0; index < first.size(); index++) {
      if (!identifiersEqual(first.get(index), second.get(index))) {
        return false;
      }
    }
    return true;
  }

  private static StandardTableDefinition getDynamicOverwriteDefinition(TableInfo destinationTable) {
    TableDefinition destinationDefinition = destinationTable.getDefinition();
    Preconditions.checkArgument(
        destinationDefinition instanceof StandardTableDefinition,
        "Dynamic overwrite requires a standard destination table, but %s is %s",
        fullTableName(destinationTable.getTableId()),
        destinationDefinition.getType());
    StandardTableDefinition standardDefinition = (StandardTableDefinition) destinationDefinition;
    TimePartitioning timePartitioning = standardDefinition.getTimePartitioning();
    RangePartitioning rangePartitioning = standardDefinition.getRangePartitioning();
    Preconditions.checkArgument(
        timePartitioning == null || rangePartitioning == null,
        "Dynamic overwrite destination table %s cannot have both time and range partitioning",
        fullTableName(destinationTable.getTableId()));
    Preconditions.checkArgument(
        timePartitioning != null || rangePartitioning != null,
        "Dynamic overwrite requires a partitioned destination table, but %s is unpartitioned",
        fullTableName(destinationTable.getTableId()));
    Preconditions.checkArgument(
        timePartitioning == null || timePartitioning.getField() != null,
        "Dynamic overwrite does not support ingestion-time partitioned destination table %s",
        fullTableName(destinationTable.getTableId()));
    return standardDefinition;
  }

  private static void checkLayoutOption(
      boolean compatible, String option, Object requestedValue, Object destinationValue) {
    Preconditions.checkArgument(
        compatible,
        "Destination table layout is incompatible with dynamic overwrite: requested %s=%s, "
            + "but the existing destination has %s=%s",
        option,
        requestedValue,
        option,
        destinationValue);
  }

  public TableId createTempTableId(TableId destinationTableId) {
    String tempProject = materializationProject.orElseGet(destinationTableId::getProject);
    String tempDataset = materializationDataset.orElseGet(destinationTableId::getDataset);
    String tableName = destinationTableId.getTable() + System.nanoTime();
    TableId tempTableId =
        tempProject == null
            ? TableId.of(tempDataset, tableName)
            : TableId.of(tempProject, tempDataset, tableName);
    return tempTableId;
  }

  /**
   * Deletes this table in BigQuery.
   *
   * @param tableId The TableId of the table to be deleted.
   * @return True if the operation was successful, false otherwise.
   */
  public boolean deleteTable(TableId tableId) {
    log.info("Deleting table " + fullTableName(tableId));
    return bigQuery.delete(tableId);
  }

  private Job copyData(
      TableId sourceTableId,
      TableId destinationTableId,
      JobInfo.WriteDisposition writeDisposition) {
    String queryFormat = "SELECT * FROM `%s`";
    String temporaryTableName = fullTableName(sourceTableId);
    String sqlQuery = String.format(queryFormat, temporaryTableName);
    QueryJobConfiguration queryConfig =
        jobConfigurationFactory
            .createQueryJobConfigurationBuilder(sqlQuery, Collections.emptyMap())
            .setUseLegacySql(false)
            .setDestinationTable(destinationTableId)
            .setWriteDisposition(writeDisposition)
            .build();

    return create(JobInfo.newBuilder(queryConfig).build());
  }

  public boolean isTablePartitioned(TableId tableId) {
    TableInfo table = getTable(tableId);
    if (table == null) {
      return false;
    }
    TableDefinition tableDefinition = table.getDefinition();
    if (tableDefinition instanceof StandardTableDefinition) {
      StandardTableDefinition sdt = (StandardTableDefinition) tableDefinition;
      return sdt.getTimePartitioning() != null || sdt.getRangePartitioning() != null;
    }
    return false;
  }

  /**
   * Overwrites the partitions of the destination table, using the partitions from the given
   * temporary table, transactionally.
   *
   * @param temporaryTableId The {@code TableId} representing the temporary-table.
   * @param destinationTableId The {@code TableId} representing the destination table.
   * @return The {@code Job} object representing this operation (which can be tracked to wait until
   *     it has finished successfully).
   */
  public Job overwriteDestinationWithTemporaryDynamicPartitons(
      TableId temporaryTableId, TableId destinationTableId) {
    TableInfo destinationTable = getTable(destinationTableId);
    Preconditions.checkArgument(
        destinationTable != null,
        "Dynamic overwrite destination table %s no longer exists",
        fullTableName(destinationTableId));
    TableDefinition destinationDefinition = destinationTable.getDefinition();
    if (destinationDefinition instanceof StandardTableDefinition) {
      StandardTableDefinition standardDefinition = (StandardTableDefinition) destinationDefinition;
      if (standardDefinition.getTimePartitioning() == null
          && standardDefinition.getRangePartitioning() == null) {
        return overwriteDestinationWithTemporary(temporaryTableId, destinationTableId);
      }
    }
    StandardTableDefinition standardDefinition = getDynamicOverwriteDefinition(destinationTable);
    return overwriteDestinationWithTemporaryDynamicPartitons(
        temporaryTableId, destinationTable, standardDefinition);
  }

  /**
   * Revalidates the destination table's partitioning and clustering layout against the requested
   * options, then dynamically overwrites affected destination partitions from the temporary table.
   */
  public Job overwriteDestinationWithTemporaryDynamicPartitons(
      TableId temporaryTableId, DestinationValidationOptions requestedOptions) {
    TableInfo destinationTable = getTable(requestedOptions.getTableId());
    Preconditions.checkArgument(
        destinationTable != null,
        "Dynamic overwrite destination table %s no longer exists",
        fullTableName(requestedOptions.getTableId()));
    StandardTableDefinition destinationDefinition =
        validateDestinationTableLayout(destinationTable, requestedOptions);
    return overwriteDestinationWithTemporaryDynamicPartitons(
        temporaryTableId, destinationTable, destinationDefinition);
  }

  private Job overwriteDestinationWithTemporaryDynamicPartitons(
      TableId temporaryTableId,
      TableInfo destinationTable,
      StandardTableDefinition destinationDefinition) {
    String destinationTableName = fullTableName(destinationTable.getTableId());
    String temporaryTableName = fullTableName(temporaryTableId);
    String sqlQuery;
    TimePartitioning timePartitioning = destinationDefinition.getTimePartitioning();
    if (timePartitioning != null) {
      sqlQuery =
          getQueryForTimePartitionedTable(
              destinationTableName, temporaryTableName, destinationDefinition, timePartitioning);
    } else {
      RangePartitioning rangePartitioning = destinationDefinition.getRangePartitioning();
      sqlQuery =
          getQueryForRangePartitionedTable(
              destinationTableName, temporaryTableName, destinationDefinition, rangePartitioning);
    }

    QueryJobConfiguration queryConfig =
        jobConfigurationFactory
            .createQueryJobConfigurationBuilder(sqlQuery, Collections.emptyMap())
            .setUseLegacySql(false)
            .build();
    return create(JobInfo.newBuilder(queryConfig).build());
  }

  /**
   * Overwrites the given destination table, with all the data from the given temporary table,
   * transactionally.
   *
   * @param temporaryTableId The {@code TableId} representing the temporary-table.
   * @param destinationTableId The {@code TableId} representing the destination table.
   * @return The {@code Job} object representing this operation (which can be tracked to wait until
   *     it has finished successfully).
   */
  public Job overwriteDestinationWithTemporary(
      TableId temporaryTableId, TableId destinationTableId) {
    String queryFormat =
        "MERGE `%s`\n"
            + "USING (SELECT * FROM `%s`)\n"
            + "ON FALSE\n"
            + "WHEN NOT MATCHED THEN INSERT ROW\n"
            + "WHEN NOT MATCHED BY SOURCE THEN DELETE";

    String destinationTableName = fullTableName(destinationTableId);
    String temporaryTableName = fullTableName(temporaryTableId);
    String sqlQuery = String.format(queryFormat, destinationTableName, temporaryTableName);
    QueryJobConfiguration queryConfig =
        jobConfigurationFactory
            .createQueryJobConfigurationBuilder(sqlQuery, Collections.emptyMap())
            .setUseLegacySql(false)
            .build();

    return create(JobInfo.newBuilder(queryConfig).build());
  }

  /**
   * Appends all the data from the given temporary table, to the given destination table,
   * transactionally.
   *
   * @param temporaryTableId The {@code TableId} representing the temporary-table.
   * @param destinationTableId The {@code TableId} representing the destination table.
   * @return The {@code Job} object representing this operation (which can be tracked to wait until
   *     it has finished successfully).
   */
  public Job appendDestinationWithTemporary(TableId temporaryTableId, TableId destinationTableId) {
    return copyData(temporaryTableId, destinationTableId, JobInfo.WriteDisposition.WRITE_APPEND);
  }

  /**
   * Creates a String appropriately formatted for BigQuery Storage Write API representing the given
   * table.
   *
   * @param tableId The {@code TableId} representing the given object.
   * @return The formatted String.
   */
  public String createTablePathForBigQueryStorage(TableId tableId) {
    Preconditions.checkNotNull(tableId, "tableId cannot be null");
    // We need the full path for the createWriteStream method. We used to have it by creating the
    // table and then taking its full tableId, but that caused an issue with the ErrorIfExists
    // implementation (now the check, done in another place is positive). To solve it, we do what
    // the BigQuery client does on Table ID with no project - take the BigQuery client own project
    // ID.  This gives us the same behavior but allows us to defer the table creation to the last
    // minute.
    String project = tableId.getProject() != null ? tableId.getProject() : getProjectId();
    return String.format(
        "projects/%s/datasets/%s/tables/%s", project, tableId.getDataset(), tableId.getTable());
  }

  public TableInfo getReadTable(ReadTableOptions options) {
    Optional<String> query = options.query();
    // first, let check if this is a query
    if (query.isPresent()) {
      // in this case, let's materialize it and use it as the table
      validateViewsEnabled(options);
      String sql = query.get();
      return materializeQueryToTable(
          sql,
          options.expirationTimeInMinutes(),
          options.getQueryParameterHelper(),
          options.getKmsKeyName());
    }

    TableInfo table = getTable(options.tableId());
    if (table == null) {
      return null;
    }

    TableDefinition tableDefinition = table.getDefinition();
    TableDefinition.Type tableType = tableDefinition.getType();
    if (TableDefinition.Type.TABLE == tableType
        || TableDefinition.Type.EXTERNAL == tableType
        || TableDefinition.Type.SNAPSHOT == tableType) {
      return table;
    }
    if (TableDefinition.Type.VIEW == tableType
        || TableDefinition.Type.MATERIALIZED_VIEW == tableType) {
      validateViewsEnabled(options);
      // view materialization is done in a lazy manner, so it can occur only when the data is read
      return table;
    }
    // not regular table or a view
    throw new BigQueryConnectorException(
        BigQueryErrorCode.UNSUPPORTED,
        String.format(
            "Table type '%s' of table '%s.%s' is not supported",
            tableType, table.getTableId().getDataset(), table.getTableId().getTable()));
  }

  /**
   * Returns the schema of the table/query/view. Uses dryRun to get the query schema instead of
   * materializing it.
   *
   * @param options The {@code ReadTableOptions} options for reading the data source.
   * @return The schema.
   */
  public Schema getReadTableSchema(ReadTableOptions options) {
    Optional<String> query = options.query();
    // lazy materialization if it's a query
    if (query.isPresent()) {
      validateViewsEnabled(options);
      String sql = query.get();
      return getQueryResultSchema(
          sql, Collections.emptyMap(), options.getQueryParameterHelper(), options.getKmsKeyName());
    }
    TableInfo table = getReadTable(options);
    return table != null ? table.getDefinition().getSchema() : null;
  }

  private void validateViewsEnabled(ReadTableOptions options) {
    if (!options.viewsEnabled()) {
      throw new BigQueryConnectorException(
          BigQueryErrorCode.UNSUPPORTED,
          String.format(
              "Views are not enabled. You can enable views by setting '%s' to true. Notice"
                  + " additional cost may occur.",
              options.viewEnabledParamName()));
    }
  }

  DatasetId toDatasetId(TableId tableId) {
    return DatasetId.of(tableId.getProject(), tableId.getDataset());
  }

  public String getProjectId() {
    return bigQuery.getOptions().getProjectId();
  }

  /** Returns the identity of the principal the client authenticates as, if known. */
  Optional<BigQueryCallerIdentity> getCallerIdentity() {
    return callerIdentity;
  }

  public Iterable<Dataset> listDatasets() {
    return listDatasetsForProject(getProjectId());
  }

  public Iterable<Dataset> listDatasetsForProject(String projectId) {
    return bigQuery.listDatasets(projectId).iterateAll();
  }

  public Iterable<Table> listTables(DatasetId datasetId, TableDefinition.Type... types) {
    Set<TableDefinition.Type> allowedTypes = ImmutableSet.copyOf(types);
    Iterable<Table> allTables = bigQuery.listTables(datasetId).iterateAll();
    return StreamSupport.stream(allTables.spliterator(), false)
        .filter(table -> allowedTypes.contains(table.getDefinition().getType()))
        .collect(ImmutableList.toImmutableList());
  }

  public Table update(TableInfo table) {
    return bigQuery.update(table);
  }

  public Job createAndWaitFor(JobConfiguration jobConfiguration, JobOperation operation) {
    JobInfo jobInfo = JobInfo.of(jobConfiguration);
    Job job = bigQuery.create(jobInfo);

    log.info("Submitted job {}. jobId: {}", jobConfiguration, job.getJobId());

    try {
      Job completedJob = job.waitFor();
      if (completedJob == null) {
        throw new BigQueryException(
            BaseHttpServiceException.UNKNOWN_CODE,
            String.format("Failed to run the job [%s], got null back", job));
      }
      if (completedJob.getStatus().getError() != null) {
        throw new BigQueryException(
            BaseHttpServiceException.UNKNOWN_CODE,
            String.format(
                "Failed to run the job [%s], due to '%s'", completedJob.getStatus().getError()));
      }
      logJobTelemetry(completedJob, operation);
      return completedJob;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new BigQueryException(
          BaseHttpServiceException.UNKNOWN_CODE,
          String.format("Failed to run the job [%s], task was interrupted", job),
          e);
    }
  }

  private void logJobTelemetry(Job completedJob, JobOperation operation) {
    if (completedJob == null) {
      return;
    }
    JobStatistics stats = completedJob.getStatistics();
    if (stats != null && stats.getStartTime() != null && stats.getEndTime() != null) {
      long duration = stats.getEndTime() - stats.getStartTime();
      JobConfiguration config = completedJob.getConfiguration();
      JobConfiguration.Type type = config != null ? config.getType() : null;
      JobId jobId = completedJob.getJobId();
      String jobIdStr = jobId != null ? jobId.getJob() : "unknown";
      log.info(
          "BigQuery {} job {} ({}) completed in {}ms",
          type,
          jobIdStr,
          operation.getDescription(),
          duration);
    }
  }

  Job create(JobInfo jobInfo) {
    return bigQuery.create(jobInfo);
  }

  public TableResult query(String sql) {
    try {
      return bigQuery.query(
          jobConfigurationFactory
              .createQueryJobConfigurationBuilder(sql, Collections.emptyMap())
              .build());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new BigQueryException(
          BaseHttpServiceException.UNKNOWN_CODE,
          String.format("Failed to run the query [%s]", sql),
          e);
    }
  }

  String createSql(
      TableId table,
      ImmutableList<String> requiredColumns,
      String[] filters,
      OptionalLong snapshotTimeMillis) {
    String columns =
        requiredColumns.isEmpty()
            ? "*"
            : requiredColumns.stream()
                .map(column -> String.format("`%s`", column))
                .collect(Collectors.joining(","));

    return createSql(table, columns, filters, snapshotTimeMillis);
  }

  // assuming the SELECT part is properly formatted, can be used to call functions such as COUNT and
  // SUM
  String createSql(
      TableId table, String formattedQuery, String[] filters, OptionalLong snapshotTimeMillis) {
    String tableName = fullTableName(table);

    String whereClause = createWhereClause(filters).map(clause -> "WHERE " + clause).orElse("");

    // FOR SYSTEM_TIME AS OF belongs to the table reference, so it goes before the WHERE clause.
    String snapshotTimeClause =
        snapshotTimeMillis.isPresent()
            ? String.format(
                " FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(%d)", snapshotTimeMillis.getAsLong())
            : "";

    String sql =
        String.format("SELECT %s FROM `%s`%s", formattedQuery, tableName, snapshotTimeClause);
    return whereClause.isEmpty() ? sql : sql + " " + whereClause;
  }

  public static String fullTableName(TableId tableId) {
    if (tableId.getProject() == null) {
      return String.format("%s.%s", tableId.getDataset(), tableId.getTable());
    } else {
      return String.format(
          "%s.%s.%s", tableId.getProject(), tableId.getDataset(), tableId.getTable());
    }
  }

  /**
   * Returns the number of rows in a table, view or materialized view by running a BigQuery SQL
   * {@code SELECT COUNT(*)} query.
   *
   * <p>Callers must only pass connector-generated SQL predicates in {@code filter} (never raw
   * user-supplied {@code filter} options), because {@code filter} is interpolated directly into the
   * query's {@code WHERE} clause.
   *
   * @param tableId the table to count the rows of
   * @param filter an optional connector-generated SQL predicate that the counted rows match
   * @param snapshotTimeMillis if present, counts the rows of a table as they were at this time
   *     (time travel). It's ignored for views and materialized views.
   * @return the number of rows
   */
  public long calculateTableSize(
      TableId tableId, Optional<String> filter, OptionalLong snapshotTimeMillis) {
    return calculateTableSize(getTable(tableId), filter, snapshotTimeMillis);
  }

  /**
   * Returns the number of rows in a table, view or materialized view by running a BigQuery SQL
   * {@code SELECT COUNT(*)} query.
   *
   * <p>Callers must only pass connector-generated SQL predicates in {@code filter} (never raw
   * user-supplied {@code filter} options), because {@code filter} is interpolated directly into the
   * query's {@code WHERE} clause.
   *
   * @param tableInfo the table to count the rows of
   * @param filter an optional connector-generated SQL predicate that the counted rows match
   * @param snapshotTimeMillis if present, counts the rows of a table as they were at this time
   *     (time travel). It's ignored for views and materialized views.
   * @return the number of rows
   */
  public long calculateTableSize(
      TableInfo tableInfo, Optional<String> filter, OptionalLong snapshotTimeMillis) {
    return getNumberOfRows(createTableSizeSql(tableInfo, filter, snapshotTimeMillis));
  }

  // VisibleForTesting
  static String createTableSizeSql(
      TableInfo tableInfo, Optional<String> filter, OptionalLong snapshotTimeMillis) {
    TableDefinition.Type type = tableInfo.getDefinition().getType();
    String table = fullTableName(tableInfo.getTableId());
    if (type == TableDefinition.Type.VIEW || type == TableDefinition.Type.MATERIALIZED_VIEW) {
      // Like the read session, which doesn't apply the snapshot time to views.
      String whereClause = filter.map(f -> "WHERE " + f).orElse("");
      return String.format("SELECT COUNT(*) from `%s` %s", table, whereClause);
    }
    if (type != TableDefinition.Type.EXTERNAL && type != TableDefinition.Type.TABLE) {
      throw new IllegalArgumentException(
          String.format("Unsupported table type %s for table %s", type, table));
    }
    // FOR SYSTEM_TIME AS OF belongs to the table reference, so it goes before the WHERE clause.
    String tableReference =
        snapshotTimeMillis.isPresent()
            ? String.format(
                "`%s` FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(%d)",
                table, snapshotTimeMillis.getAsLong())
            : String.format("`%s`", table);
    if (filter.isPresent()) {
      return String.format("SELECT COUNT(*) from %s WHERE %s", tableReference, filter.get());
    }
    if (isBigQueryNativeTable(tableInfo)
        && tableInfo.getRequirePartitionFilter() != null
        && tableInfo.getRequirePartitionFilter()) {
      List<String> partitioningFields = getPartitionFields(tableInfo);
      if (partitioningFields.isEmpty()) {
        throw new IllegalStateException(
            "Could not find partitioning columns for table requiring partition filter: "
                + tableInfo.getTableId());
      }
      return String.format(
          "SELECT COUNT(*) from %s WHERE %s IS NOT NULL",
          tableReference, partitioningFields.get(0));
    }
    return String.format("SELECT COUNT(*) from %s", tableReference);
  }

  private long getNumberOfRows(String sql) {
    TableResult result = query(sql);
    long numberOfRows = result.iterateAll().iterator().next().get(0).getLongValue();
    return numberOfRows;
  }

  /**
   * Runs the provided query on BigQuery and saves the result in a temporary table.
   *
   * @param querySql the query to be run
   * @param expirationTimeInMinutes the expiration time of the temporary table
   * @param queryParameterHelper the query parameter helper
   * @param kmsKeyName optional KMS key name to be used for encrypting the temporary table
   * @return a reference to the table
   */
  public TableInfo materializeQueryToTable(
      String querySql,
      int expirationTimeInMinutes,
      QueryParameterHelper queryParameterHelper,
      Optional<String> kmsKeyName) {
    Optional<TableId> tableId =
        materializationDataset.map(ignored -> createDestinationTableWithoutReference());
    return materializeTable(
        querySql, tableId, expirationTimeInMinutes, queryParameterHelper, kmsKeyName);
  }

  TableId createDestinationTableWithoutReference() {
    return createDestinationTable(Optional.empty(), Optional.empty());
  }

  TableId createDestinationTable(
      Optional<String> referenceProject, Optional<String> referenceDataset) {
    String project = materializationProject.orElse(referenceProject.orElse(null));
    String dataset = materializationDataset.orElse(referenceDataset.orElse(null));
    String name =
        String.format(
            "_bqc_%s", UUID.randomUUID().toString().toLowerCase(Locale.ENGLISH).replace("-", ""));
    return project == null ? TableId.of(dataset, name) : TableId.of(project, dataset, name);
  }

  /**
   * Runs the provided query on BigQuery and saves the result in a temporary table.
   *
   * @param querySql the query to be run
   * @param additionalQueryJobLabels the labels to insert on the query job
   * @return a reference to the table
   */
  public TableInfo materializeQueryToTable(
      String querySql,
      int expirationTimeInMinutes,
      Map<String, String> additionalQueryJobLabels,
      QueryParameterHelper queryParameterHelper) {
    return materializeQueryToTable(
        querySql,
        expirationTimeInMinutes,
        additionalQueryJobLabels,
        queryParameterHelper,
        Optional.empty());
  }

  /**
   * Runs the provided query on BigQuery and saves the result in a temporary table.
   *
   * @param querySql the query to be run
   * @param additionalQueryJobLabels the labels to insert on the query job
   * @return a reference to the table
   */
  public TableInfo materializeQueryToTable(
      String querySql,
      int expirationTimeInMinutes,
      Map<String, String> additionalQueryJobLabels,
      QueryParameterHelper queryParameterHelper,
      Optional<String> kmsKeyName) {
    Optional<TableId> destinationTableId =
        materializationDataset.map(ignored -> createDestinationTableWithoutReference());
    TempTableBuilder tableBuilder =
        new TempTableBuilder(
            this,
            querySql,
            destinationTableId,
            expirationTimeInMinutes,
            jobConfigurationFactory,
            additionalQueryJobLabels,
            queryParameterHelper,
            kmsKeyName);

    return materializeTable(tableBuilder);
  }

  /**
   * Runs the provided query on BigQuery and saves the result in a temporary table. This method is
   * intended to be used to materialize views, so the view location (based on its TableId) is taken
   * as a location for the temporary table, removing the need to set the materializationProject and
   * materializationDataset properties
   *
   * @param querySql the query to be run
   * @param viewId the view the query came from
   * @return a reference to the table
   */
  public TableInfo materializeViewToTable(
      String querySql, TableId viewId, int expirationTimeInMinutes) {
    TableId tableId =
        createDestinationTable(
            Optional.ofNullable(viewId.getProject()), Optional.ofNullable(viewId.getDataset()));
    return materializeTable(
        querySql,
        Optional.of(tableId),
        expirationTimeInMinutes,
        QueryParameterHelper.none(),
        Optional.empty());
  }

  public Schema getQueryResultSchema(
      String querySql,
      Map<String, String> additionalQueryJobLabels,
      QueryParameterHelper queryParameterHelper) {
    return getQueryResultSchema(
        querySql, additionalQueryJobLabels, queryParameterHelper, Optional.empty());
  }

  public Schema getQueryResultSchema(
      String querySql,
      Map<String, String> additionalQueryJobLabels,
      QueryParameterHelper queryParameterHelper,
      Optional<String> kmsKeyName) {
    QueryJobConfiguration.Builder builder =
        jobConfigurationFactory
            .createParameterizedQueryJobConfigurationBuilder(
                querySql, additionalQueryJobLabels, queryParameterHelper)
            .setDryRun(true);
    kmsKeyName.ifPresent(
        k ->
            builder.setDestinationEncryptionConfiguration(
                EncryptionConfiguration.newBuilder().setKmsKeyName(k).build()));
    JobInfo jobInfo = JobInfo.of(builder.build());

    log.info("running query dryRun {}", querySql);
    JobInfo completedJobInfo = create(jobInfo);
    if (completedJobInfo.getStatus().getError() != null) {
      throw BigQueryUtil.convertToBigQueryException(completedJobInfo.getStatus().getError());
    }
    JobStatistics.QueryStatistics queryStatistics = completedJobInfo.getStatistics();
    return queryStatistics.getSchema();
  }

  private TableInfo materializeTable(
      String querySql,
      Optional<TableId> destinationTableId,
      int expirationTimeInMinutes,
      QueryParameterHelper queryParameterHelper) {
    return materializeTable(
        querySql,
        destinationTableId,
        expirationTimeInMinutes,
        queryParameterHelper,
        Optional.empty());
  }

  private TableInfo materializeTable(
      String querySql,
      Optional<TableId> destinationTableId,
      int expirationTimeInMinutes,
      QueryParameterHelper queryParameterHelper,
      Optional<String> kmsKeyName) {
    return materializeTable(
        new TempTableBuilder(
            this,
            querySql,
            destinationTableId,
            expirationTimeInMinutes,
            jobConfigurationFactory,
            Collections.emptyMap(),
            queryParameterHelper,
            kmsKeyName));
  }

  private TableInfo materializeTable(TempTableBuilder tmpTableBuilder) {
    try {
      Optional<DestinationTableCacheKey> cacheKey = createDestinationTableCacheKey(tmpTableBuilder);
      if (!cacheKey.isPresent()) {
        return tmpTableBuilder.call();
      }
      CachedEntry<TableInfo> cachedEntry = destinationTableCache.getIfPresent(cacheKey.get());
      if (cachedEntry != null) {
        if (cachedEntry.isFresh(ticker.read(), cacheExpirationTimeInMinutes)) {
          return cachedEntry.getValue();
        }
        // Older than this client accepts, even if it may still be fresh for its writer.
        destinationTableCache.asMap().remove(cacheKey.get(), cachedEntry);
      }
      // Concurrent clients with the same key wait for a single materialization.
      return destinationTableCache
          .get(cacheKey.get(), () -> new CachedEntry<>(tmpTableBuilder.call(), ticker.read()))
          .getValue();
    } catch (ExecutionException | UncheckedExecutionException e) {
      throw destinationTableCreationFailed(tmpTableBuilder.querySql, e.getCause());
    } catch (Exception e) {
      throw destinationTableCreationFailed(tmpTableBuilder.querySql, e);
    }
  }

  private static BigQueryConnectorException destinationTableCreationFailed(
      String querySql, Throwable cause) {
    return new BigQueryConnectorException(
        BigQueryErrorCode.BIGQUERY_VIEW_DESTINATION_TABLE_CREATION_FAILED,
        String.format("Error creating destination table using the following query: [%s]", querySql),
        cause);
  }

  /**
   * Returns the key of the materialized query result in the destination table cache, or empty if
   * the result must not be cached.
   */
  private Optional<DestinationTableCacheKey> createDestinationTableCacheKey(
      TempTableBuilder tmpTableBuilder) {
    if (cacheExpirationTimeInMinutes <= 0 || !callerIdentity.isPresent()) {
      return Optional.empty();
    }
    BigQueryOptions options = bigQuery.getOptions();
    return Optional.of(
        new DestinationTableCacheKey(
            callerIdentity.get(),
            Optional.ofNullable(options.getProjectId()),
            Optional.ofNullable(options.getLocation()),
            Optional.ofNullable(options.getHost()),
            tmpTableBuilder.tempTable.map(TableId::getProject),
            tmpTableBuilder.tempTable.map(TableId::getDataset),
            tmpTableBuilder.kmsKeyName,
            tmpTableBuilder.expirationTimeInMinutes,
            tmpTableBuilder.querySql,
            tmpTableBuilder.queryParameterHelper));
  }

  public JobStatistics.LoadStatistics loadDataIntoTable(
      LoadDataOptions options,
      List<String> sourceUris,
      FormatOptions formatOptions,
      JobInfo.WriteDisposition writeDisposition,
      Optional<Schema> schema,
      TableId destinationTable) {
    return loadDataIntoTable(
        options, sourceUris, formatOptions, writeDisposition, schema, destinationTable, true);
  }

  /**
   * Loads data from GCS into the destination table, optionally applying destination table layout
   * options (partitioning and clustering) to the load job configuration.
   */
  public JobStatistics.LoadStatistics loadDataIntoTable(
      LoadDataOptions options,
      List<String> sourceUris,
      FormatOptions formatOptions,
      JobInfo.WriteDisposition writeDisposition,
      Optional<Schema> schema,
      TableId destinationTable,
      boolean applyDestinationTableLayoutOptions) {
    prepareRangePartitionRequireFilterBeforeLoad(
        options, destinationTable, schema, applyDestinationTableLayoutOptions);

    LoadJobConfiguration.Builder jobConfiguration =
        jobConfigurationFactory
            .createLoadJobConfigurationBuilder(destinationTable, sourceUris, formatOptions)
            .setCreateDisposition(JobInfo.CreateDisposition.CREATE_IF_NEEDED)
            .setWriteDisposition(writeDisposition);

    if (schema.isPresent()) {
      jobConfiguration.setSchema(schema.get());
    } else {
      // no schema, probably table does not exist
      jobConfiguration.setAutodetect(true);
    }

    options.getCreateDisposition().ifPresent(jobConfiguration::setCreateDisposition);

    if (applyDestinationTableLayoutOptions) {
      configureDestinationTablePartitioning(options, jobConfiguration);
      options
          .getClusteredFields()
          .ifPresent(
              clusteredFields -> {
                Clustering clustering = Clustering.newBuilder().setFields(clusteredFields).build();
                jobConfiguration.setClustering(clustering);
              });
    }

    if (options.isUseAvroLogicalTypes()) {
      jobConfiguration.setUseAvroLogicalTypes(true);
    }

    if (!options.getDecimalTargetTypes().isEmpty()) {
      jobConfiguration.setDecimalTargetTypes(options.getDecimalTargetTypes());
    }

    if (!options.getLoadSchemaUpdateOptions().isEmpty()) {
      jobConfiguration.setSchemaUpdateOptions(options.getLoadSchemaUpdateOptions());
    }

    options
        .getKmsKeyName()
        .ifPresent(
            destinationTableKmsKeyName ->
                jobConfiguration.setDestinationEncryptionConfiguration(
                    EncryptionConfiguration.newBuilder()
                        .setKmsKeyName(destinationTableKmsKeyName)
                        .build()));

    Job finishedJob = null;
    try {
      finishedJob = createAndWaitFor(jobConfiguration.build(), JobOperation.LOAD_DATA_FROM_GCS);

      if (finishedJob.getStatus().getError() != null) {
        throw new BigQueryException(
            BaseHttpServiceException.UNKNOWN_CODE,
            String.format(
                "Failed to load to %s in job %s. BigQuery error was '%s'",
                BigQueryUtil.friendlyTableName(options.getTableId()),
                finishedJob.getJobId(),
                finishedJob.getStatus().getError().getMessage()),
            finishedJob.getStatus().getError());
      } else {
        log.info(
            "Done loading to {}. jobId: {}",
            BigQueryUtil.friendlyTableName(options.getTableId()),
            finishedJob.getJobId());
        return finishedJob.getStatistics();
      }
    } catch (Exception e) {
      if (finishedJob == null) {
        log.error(
            "Unable to create the job to load to {}",
            BigQueryUtil.friendlyTableName(options.getTableId()));
        throw e;
      }
      TimePartitioning.Type partitionType = options.getPartitionTypeOrDefault();

      if (e.getMessage()
              .equals(
                  String.format("Cannot output %s partitioned data in LegacySQL", partitionType))
          && formatOptions.equals(FormatOptions.parquet())) {
        throw new BigQueryException(
            0,
            String.format(
                "%s time partitioning is not available "
                    + "for load jobs from PARQUET in this project yet. Please replace the intermediate "
                    + "format to AVRO or contact your account manager to enable this.",
                partitionType),
            e);
      }
      JobId jobId = finishedJob.getJobId();
      log.warn(
          String.format(
              "Failed to load the data into BigQuery, JobId for debug purposes is [%s:%s.%s]",
              jobId.getProject(), jobId.getLocation(), jobId.getJob()));
      throw new BigQueryException(0, "Problem loading data into BigQuery", e);
    }
  }

  private void prepareRangePartitionRequireFilterBeforeLoad(
      LoadDataOptions options,
      TableId destinationTableId,
      Optional<Schema> schema,
      boolean applyDestinationTableLayoutOptions) {
    if (!applyDestinationTableLayoutOptions
        || !options.getPartitionRange().isPresent()
        || !options.getPartitionRequireFilter().isPresent()) {
      return;
    }

    boolean requestedRequirePartitionFilter = options.getPartitionRequireFilter().get();
    TableInfo existingDestinationTable = getTable(destinationTableId);
    if (existingDestinationTable != null) {
      TableDefinition destinationDefinition = existingDestinationTable.getDefinition();
      if (destinationDefinition instanceof StandardTableDefinition
          && ((StandardTableDefinition) destinationDefinition).getRangePartitioning() != null) {
        boolean existingRequirePartitionFilter =
            Boolean.TRUE.equals(existingDestinationTable.getRequirePartitionFilter());
        if (requestedRequirePartitionFilter != existingRequirePartitionFilter) {
          log.warn(
              "Requested partitionRequireFilter={} does not match existing destination table {} "
                  + "(partitionRequireFilter={}); leaving existing table setting unchanged",
              requestedRequirePartitionFilter,
              fullTableName(destinationTableId),
              existingRequirePartitionFilter);
        }
      } else {
        log.warn(
            "Existing destination table {} is not range-partitioned; skipping "
                + "partitionRequireFilter pre-creation",
            fullTableName(destinationTableId));
      }
      return;
    }

    if (!requestedRequirePartitionFilter) {
      return;
    }

    JobInfo.CreateDisposition effectiveCreateDisposition =
        options.getCreateDisposition().orElse(JobInfo.CreateDisposition.CREATE_IF_NEEDED);
    if (effectiveCreateDisposition != JobInfo.CreateDisposition.CREATE_IF_NEEDED) {
      return;
    }

    if (!schema.isPresent()) {
      log.warn(
          "Cannot pre-create range-partitioned table {} with partitionRequireFilter=true because "
              + "no schema was provided; proceeding with load job",
          fullTableName(destinationTableId));
      return;
    }

    String partitionField =
        options
            .getPartitionField()
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        "partitionField must be configured with range partitioning options"));
    StandardTableDefinition.Builder tableDefinitionBuilder =
        StandardTableDefinition.newBuilder()
            .setSchema(schema.get())
            .setRangePartitioning(
                RangePartitioning.newBuilder()
                    .setField(partitionField)
                    .setRange(options.getPartitionRange().get())
                    .build());
    options
        .getClusteredFields()
        .ifPresent(
            clusteredFields ->
                tableDefinitionBuilder.setClustering(
                    Clustering.newBuilder().setFields(clusteredFields).build()));
    TableInfo.Builder tableInfoBuilder =
        TableInfo.newBuilder(destinationTableId, tableDefinitionBuilder.build())
            .setRequirePartitionFilter(true);
    options
        .getKmsKeyName()
        .ifPresent(
            kmsKeyName ->
                tableInfoBuilder.setEncryptionConfiguration(
                    EncryptionConfiguration.newBuilder().setKmsKeyName(kmsKeyName).build()));
    try {
      bigQuery.create(tableInfoBuilder.build());
    } catch (BigQueryException e) {
      if (e.getCode() == 409) {
        log.warn(
            "Range-partitioned table {} was created concurrently before load; proceeding with "
                + "load job",
            fullTableName(destinationTableId));
      } else {
        throw e;
      }
    }
  }

  private static void configureDestinationTablePartitioning(
      LoadDataOptions options, LoadJobConfiguration.Builder jobConfiguration) {
    Optional<RangePartitioning.Range> partitionRange = options.getPartitionRange();
    if (partitionRange.isPresent()) {
      if (options.getPartitionType().isPresent()
          || options.getPartitionExpirationMs().isPresent()) {
        log.warn(
            "Ignoring time partitioning options (partitionType/partitionExpirationMs) because "
                + "range partitioning options are configured");
      }
      String partitionField =
          options
              .getPartitionField()
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          "partitionField must be configured with range partitioning options"));
      jobConfiguration.setRangePartitioning(
          RangePartitioning.newBuilder()
              .setField(partitionField)
              .setRange(partitionRange.get())
              .build());
    } else if (options.getPartitionField().isPresent() || options.getPartitionType().isPresent()) {
      TimePartitioning.Builder timePartitionBuilder =
          TimePartitioning.newBuilder(options.getPartitionTypeOrDefault());
      options.getPartitionExpirationMs().ifPresent(timePartitionBuilder::setExpirationMs);
      options
          .getPartitionRequireFilter()
          .ifPresent(timePartitionBuilder::setRequirePartitionFilter);
      options.getPartitionField().ifPresent(timePartitionBuilder::setField);
      jobConfiguration.setTimePartitioning(timePartitionBuilder.build());
    }
  }

  /** Creates the table with the given schema, only if it does not exist yet. */
  public void createTableIfNeeded(
      TableId tableId, Schema bigQuerySchema, CreateTableOptions options) {
    if (!tableExists(tableId)) {
      createTable(tableId, bigQuerySchema, options);
    }
  }

  /**
   * Retrieves the table's metadata from the REST client, may contain more information than the
   * regular one
   */
  public Optional<com.google.api.services.bigquery.model.Table> getRestTable(TableId tableId) {
    try {
      // tableId.getProject() may be null, so we replacing it with the default project id
      String project =
          Optional.ofNullable(tableId.getProject())
              .orElseGet(() -> bigQuery.getOptions().getProjectId());
      return Optional.ofNullable(
          bigqueryRestClient
              .tables()
              .get(project, tableId.getDataset(), tableId.getTable())
              .execute());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Returns true f the dataset exists, false otherwise. */
  public boolean datasetExists(DatasetId datasetId) {
    return bigQuery.getDataset(datasetId) != null;
  }

  public void createDataset(DatasetId datasetId, Map<String, String> metadata) {
    DatasetInfo.Builder datasetInfo = DatasetInfo.newBuilder(datasetId);
    // In a non-catalog scenario, both BigQueryOptions.quotaProjectId and
    // BigQueryOptions.projectId
    // will be set to the parent projectId, as before.
    Optional.ofNullable(bigQuery.getOptions().getLocation()).ifPresent(datasetInfo::setLocation);
    if (metadata != null && !metadata.isEmpty()) {
      Optional.ofNullable(metadata.get("bigquery_location")).ifPresent(datasetInfo::setLocation);
      Optional.ofNullable(metadata.get("comment")).ifPresent(datasetInfo::setDescription);
    }
    bigQuery.create(datasetInfo.build());
  }

  public boolean deleteDataset(DatasetId datasetId, boolean cascade) {
    BigQuery.DatasetDeleteOption[] options =
        cascade
            ? new BigQuery.DatasetDeleteOption[] {BigQuery.DatasetDeleteOption.deleteContents()}
            : new BigQuery.DatasetDeleteOption[] {};
    return bigQuery.delete(datasetId, options);
  }

  public DatasetInfo getDataset(DatasetId datasetId) {
    return bigQuery.getDataset(datasetId);
  }

  public interface ReadTableOptions {
    TableId tableId();

    Optional<String> query();

    boolean viewsEnabled();

    String viewEnabledParamName();

    int expirationTimeInMinutes();

    QueryParameterHelper getQueryParameterHelper();

    default Optional<String> getKmsKeyName() {
      return Optional.empty();
    }
  }

  public interface LoadDataOptions {
    TableId getTableId();

    Optional<JobInfo.CreateDisposition> getCreateDisposition();

    Optional<String> getPartitionField();

    Optional<TimePartitioning.Type> getPartitionType();

    Optional<RangePartitioning.Range> getPartitionRange();

    TimePartitioning.Type getPartitionTypeOrDefault();

    OptionalLong getPartitionExpirationMs();

    Optional<Boolean> getPartitionRequireFilter();

    Optional<ImmutableList<String>> getClusteredFields();

    boolean isUseAvroLogicalTypes();

    List<String> getDecimalTargetTypes();

    List<JobInfo.SchemaUpdateOption> getLoadSchemaUpdateOptions();

    boolean getEnableModeCheckForSchemaFields();

    Optional<String> getKmsKeyName();
  }

  public interface CreateTableOptions {

    default Optional<String> getKmsKeyName() {
      return Optional.empty();
    }

    default Map<String, String> getBigQueryTableLabels() {
      return Collections.emptyMap();
    }

    default Optional<ImmutableList<String>> getClusteredFields() {
      return Optional.empty();
    }

    static CreateTableOptions of(
        final Optional<String> kmsKeyName,
        final Map<String, String> bigQueryTableLabels,
        final Optional<ImmutableList<String>> clusteredFields) {
      return new CreateTableOptions() {
        @Override
        public Optional<String> getKmsKeyName() {
          return kmsKeyName;
        }

        @Override
        public Map<String, String> getBigQueryTableLabels() {
          return bigQueryTableLabels;
        }

        @Override
        public Optional<ImmutableList<String>> getClusteredFields() {
          return clusteredFields;
        }
      };
    }
  }

  static class TempTableBuilder implements Callable<TableInfo> {
    final BigQueryClient bigQueryClient;
    final String querySql;
    final Optional<TableId> tempTable;
    final int expirationTimeInMinutes;
    final JobConfigurationFactory jobConfigurationFactory;
    final Map<String, String> additionalQueryJobLabels;
    final QueryParameterHelper queryParameterHelper;
    final Optional<String> kmsKeyName;

    TempTableBuilder(
        BigQueryClient bigQueryClient,
        String querySql,
        Optional<TableId> tempTable,
        int expirationTimeInMinutes,
        JobConfigurationFactory jobConfigurationFactory,
        Map<String, String> additionalQueryJobLabels,
        QueryParameterHelper queryParameterHelper) {
      this(
          bigQueryClient,
          querySql,
          tempTable,
          expirationTimeInMinutes,
          jobConfigurationFactory,
          additionalQueryJobLabels,
          queryParameterHelper,
          Optional.empty());
    }

    TempTableBuilder(
        BigQueryClient bigQueryClient,
        String querySql,
        Optional<TableId> tempTable,
        int expirationTimeInMinutes,
        JobConfigurationFactory jobConfigurationFactory,
        Map<String, String> additionalQueryJobLabels,
        QueryParameterHelper queryParameterHelper,
        Optional<String> kmsKeyName) {
      this.bigQueryClient = bigQueryClient;
      this.querySql = querySql;
      this.tempTable = tempTable;
      this.expirationTimeInMinutes = expirationTimeInMinutes;
      this.jobConfigurationFactory = jobConfigurationFactory;
      this.additionalQueryJobLabels = additionalQueryJobLabels;
      this.queryParameterHelper = queryParameterHelper;
      this.kmsKeyName = kmsKeyName;
    }

    @Override
    public TableInfo call() {
      return createTableFromQuery();
    }

    TableInfo createTableFromQuery() {
      if (tempTable.isPresent()) {
        log.info("DestinationTable is {}", tempTable.get());
      } else {
        log.info("DestinationTable is automatically generated");
      }
      QueryJobConfiguration.Builder queryJobConfigurationBuilder =
          jobConfigurationFactory.createParameterizedQueryJobConfigurationBuilder(
              querySql, additionalQueryJobLabels, queryParameterHelper);
      tempTable.ifPresent(queryJobConfigurationBuilder::setDestinationTable);
      kmsKeyName.ifPresent(
          k ->
              queryJobConfigurationBuilder.setDestinationEncryptionConfiguration(
                  EncryptionConfiguration.newBuilder().setKmsKeyName(k).build()));

      JobInfo jobInfo = JobInfo.of(queryJobConfigurationBuilder.build());

      log.info("running query [{}]", querySql);
      JobInfo completedJobInfo =
          bigQueryClient.waitForJob(bigQueryClient.create(jobInfo), JobOperation.MATERIALIZE_QUERY);
      if (completedJobInfo.getStatus().getError() != null) {
        throw BigQueryUtil.convertToBigQueryException(completedJobInfo.getStatus().getError());
      }
      if (tempTable.isPresent()) {
        // Registering a cleanup job
        CLEANUP_JOBS.add(() -> bigQueryClient.deleteTable(tempTable.get()));
        // add expiration time to the table
        TableInfo createdTable = bigQueryClient.getTable(tempTable.get());
        long expirationTime =
            createdTable.getCreationTime() + TimeUnit.MINUTES.toMillis(expirationTimeInMinutes);
        Table updatedTable =
            bigQueryClient.update(
                createdTable.toBuilder().setExpirationTime(expirationTime).build());
        return updatedTable;
      }
      // temp table was auto generated
      return bigQueryClient.getTable(
          ((QueryJobConfiguration) completedJobInfo.getConfiguration()).getDestinationTable());
    }
  }

  static class JobConfigurationFactory {
    private final ImmutableMap<String, String> labels;
    private final Priority queryJobPriority;

    public JobConfigurationFactory(Map<String, String> labels, Priority queryJobPriority) {
      this.labels = ImmutableMap.copyOf(labels);
      this.queryJobPriority = queryJobPriority;
    }

    QueryJobConfiguration.Builder createQueryJobConfigurationBuilder(
        String querySql, Map<String, String> additionalQueryJobLabels) {
      return createParameterizedQueryJobConfigurationBuilder(
          querySql, additionalQueryJobLabels, QueryParameterHelper.none());
    }

    QueryJobConfiguration.Builder createParameterizedQueryJobConfigurationBuilder(
        String querySql,
        Map<String, String> additionalQueryJobLabels,
        QueryParameterHelper queryParameterHelper) {

      QueryJobConfiguration.Builder builder =
          QueryJobConfiguration.newBuilder(querySql).setPriority(queryJobPriority);

      queryParameterHelper.configureBuilder(builder);

      Map<String, String> allLabels = new HashMap<>(additionalQueryJobLabels);

      if (labels != null && !labels.isEmpty()) {
        allLabels.putAll(labels);
      }

      builder.setLabels(allLabels);
      return builder;
    }

    LoadJobConfiguration.Builder createLoadJobConfigurationBuilder(
        TableId tableId, List<String> sourceUris, FormatOptions formatOptions) {
      LoadJobConfiguration.Builder builder =
          LoadJobConfiguration.newBuilder(tableId, sourceUris, formatOptions);
      if (labels != null && !labels.isEmpty()) {
        builder.setLabels(labels);
      }
      return builder;
    }
  }
}
