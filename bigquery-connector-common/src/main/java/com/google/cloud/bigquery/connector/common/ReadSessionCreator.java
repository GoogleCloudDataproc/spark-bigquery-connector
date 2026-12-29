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

import static com.google.cloud.bigquery.connector.common.BigQueryErrorCode.UNSUPPORTED;
import static java.lang.String.format;

import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.storage.v1.ArrowSerializationOptions;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableModifiers;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.protobuf.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// A helper class, also handles view materialization
public class ReadSessionCreator {

  public static final int DEFAULT_MAX_PARALLELISM = 20_000;
  public static final int MINIMAL_PARALLELISM = 1;
  public static final int DEFAULT_MIN_PARALLELISM_FACTOR = 3;

  private static final Logger log = LoggerFactory.getLogger(ReadSessionCreator.class);

  // The maximum value of the readSessionCacheDurationMins option, below the lifetime of a session.
  private static final long READ_SESSION_CACHE_MAX_DURATION_MINUTES = 300;

  /*
   * Read sessions, shared by the creators of the JVM. The key includes the caller identity, so a
   * creator never reuses a session created with other credentials (and therefore other row-level
   * and column-level access policies), and every creator applies its own
   * readSessionCacheDurationMins to the entries it reads.
   */
  private static final Cache<ReadSessionCacheKey, CachedEntry<ReadSession>> READ_SESSION_CACHE =
      CacheBuilder.newBuilder()
          .expireAfterWrite(READ_SESSION_CACHE_MAX_DURATION_MINUTES, TimeUnit.MINUTES)
          .maximumSize(1000)
          .build();

  private final ReadSessionCreatorConfig config;
  private final BigQueryClient bigQueryClient;
  private final BigQueryClientFactory bigQueryReadClientFactory;
  private final Cache<ReadSessionCacheKey, CachedEntry<ReadSession>> readSessionCache;
  private final Ticker ticker;

  public ReadSessionCreator(
      ReadSessionCreatorConfig config,
      BigQueryClient bigQueryClient,
      BigQueryClientFactory bigQueryReadClientFactory) {
    this(
        config,
        bigQueryClient,
        bigQueryReadClientFactory,
        READ_SESSION_CACHE,
        Ticker.systemTicker());
  }

  // visible for testing
  ReadSessionCreator(
      ReadSessionCreatorConfig config,
      BigQueryClient bigQueryClient,
      BigQueryClientFactory bigQueryReadClientFactory,
      Cache<ReadSessionCacheKey, CachedEntry<ReadSession>> readSessionCache,
      Ticker ticker) {
    this.config = config;
    this.bigQueryClient = bigQueryClient;
    this.bigQueryReadClientFactory = bigQueryReadClientFactory;
    this.readSessionCache = readSessionCache;
    this.ticker = ticker;
  }

  /**
   * Creates a new ReadSession for parallel reads.
   *
   * <p>Some attributes are governed by the {@link ReadSessionCreatorConfig} that this object was
   * constructed with.
   *
   * @param table The table to create the session for.
   * @param selectedFields Projection : the fields (e.g. columns) to return
   * @param filter Selection: how to filter rows that match this filter
   * @return ReadSessionResponse
   */
  public ReadSessionResponse create(
      TableId table, ImmutableList<String> selectedFields, Optional<String> filter) {
    Instant sessionPrepStartTime = Instant.now();
    TableInfo tableDetails = bigQueryClient.getTable(table);
    // selectedFields may contain dotted nested paths (e.g. "repository.url") used for Storage Read
    // API projection. Materialize the top-level structs so those same paths still match the
    // materialized table's schema. b/534631726.
    ImmutableList<String> topLevelSelectedFields =
        selectedFields.stream()
            .map(
                field -> {
                  int index = field.indexOf('.');
                  return index == -1 ? field : field.substring(0, index);
                })
            .distinct()
            .collect(ImmutableList.toImmutableList());
    TableInfo actualTable = getActualTable(tableDetails, topLevelSelectedFields, filter);

    BigQueryReadClient bigQueryReadClient = bigQueryReadClientFactory.getBigQueryReadClient();
    log.info(
        "|creation a read session for table {}, parameters: "
            + "|selectedFields=[{}],"
            + "|filter=[{}]"
            + "|snapshotTimeMillis[{}]",
        BigQueryUtil.friendlyTableName(table),
        String.join(",", selectedFields),
        filter.orElse("None"),
        config.getSnapshotTimeMillis().isPresent()
            ? String.valueOf(config.getSnapshotTimeMillis().getAsLong())
            : "None");

    String tablePath = actualTable.getTableId().getIAMResourceName();
    CreateReadSessionRequest request =
        config
            .getRequestEncodedBase()
            .map(
                value -> {
                  try {
                    return com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest.parseFrom(
                        java.util.Base64.getDecoder().decode(value));
                  } catch (com.google.protobuf.InvalidProtocolBufferException e) {
                    throw new RuntimeException("Couldn't decode:" + value, e);
                  }
                })
            .orElse(CreateReadSessionRequest.newBuilder().build());
    ReadSession.Builder requestedSession = request.getReadSession().toBuilder();
    config.getTraceId().ifPresent(traceId -> requestedSession.setTraceId(traceId));

    TableReadOptions.Builder readOptions = requestedSession.getReadOptionsBuilder();
    if (!isInputTableAView(tableDetails)) {
      filter.ifPresent(readOptions::setRowRestriction);
    }
    readOptions.addAllSelectedFields(selectedFields);
    readOptions.setArrowSerializationOptions(
        ArrowSerializationOptions.newBuilder()
            .setBufferCompression(config.getArrowCompressionCodec())
            .build());
    readOptions.setResponseCompressionCodec(config.getResponseCompressionCodec());

    int preferredMinStreamCount =
        config
            .getPreferredMinParallelism()
            .orElseGet(
                () -> {
                  int defaultPreferredMinStreamCount =
                      Math.max(
                          MINIMAL_PARALLELISM,
                          DEFAULT_MIN_PARALLELISM_FACTOR * config.getDefaultParallelism());
                  log.debug(
                      "using default preferred min parallelism [{}]",
                      defaultPreferredMinStreamCount);
                  return defaultPreferredMinStreamCount;
                });

    int maxStreamCount =
        config
            .getMaxParallelism()
            .orElseGet(
                () -> {
                  int defaultMaxStreamCount =
                      Math.max(ReadSessionCreator.DEFAULT_MAX_PARALLELISM, preferredMinStreamCount);
                  log.debug("using default max parallelism [{}]", defaultMaxStreamCount);
                  return defaultMaxStreamCount;
                });
    int minStreamCount = preferredMinStreamCount;
    if (minStreamCount > maxStreamCount) {
      minStreamCount = maxStreamCount;
      log.warn(
          "preferred min parallelism is larger than the max parallelism, therefore setting it to"
              + " max parallelism [{}]",
          minStreamCount);
    }
    Instant sessionPrepEndTime = Instant.now();

    TableModifiers.Builder modifiers = TableModifiers.newBuilder();

    if (!isInputTableAView(tableDetails)) {
      config
          .getSnapshotTimeMillis()
          .ifPresent(
              millis -> {
                Instant snapshotTime = Instant.ofEpochMilli(millis);
                modifiers.setSnapshotTime(
                    Timestamp.newBuilder()
                        .setSeconds(snapshotTime.getEpochSecond())
                        .setNanos(snapshotTime.getNano())
                        .build());
              });
    }

    CreateReadSessionRequest createReadSessionRequest =
        request
            .newBuilder()
            .setParent("projects/" + bigQueryClient.getProjectId())
            .setReadSession(
                requestedSession
                    .setDataFormat(config.getReadDataFormat())
                    .setReadOptions(readOptions)
                    .setTableModifiers(modifiers)
                    .setTable(tablePath)
                    .build())
            .setMaxStreamCount(maxStreamCount)
            .setPreferredMinStreamCount(minStreamCount)
            .build();
    Optional<ReadSessionCacheKey> cacheKey = createReadSessionCacheKey(createReadSessionRequest);
    if (cacheKey.isPresent()) {
      CachedEntry<ReadSession> cachedEntry = readSessionCache.getIfPresent(cacheKey.get());
      if (cachedEntry != null) {
        if (cachedEntry.isFresh(ticker.read(), config.getReadSessionCacheDurationMins())) {
          ReadSession readSession = cachedEntry.getValue();
          log.info("Reusing read session: {}, for table: {}", readSession.getName(), table);
          return new ReadSessionResponse(readSession, actualTable);
        }
        // Older than this creator accepts, even if it may still be fresh for its writer.
        readSessionCache.asMap().remove(cacheKey.get(), cachedEntry);
      }
    }
    ReadSession readSession = bigQueryReadClient.createReadSession(createReadSessionRequest);

    if (readSession != null) {
      Instant sessionCreationEndTime = Instant.now();
      cacheKey.ifPresent(
          key -> readSessionCache.put(key, new CachedEntry<>(readSession, ticker.read())));
      JsonObject jsonObject = new JsonObject();
      jsonObject.addProperty("readSessionName", readSession.getName());
      jsonObject.addProperty("readSessionCreationStartTime", sessionPrepStartTime.toString());
      jsonObject.addProperty("readSessionCreationEndTime", sessionCreationEndTime.toString());
      jsonObject.addProperty(
          "readSessionPrepDuration",
          Duration.between(sessionPrepStartTime, sessionPrepEndTime).toMillis());
      jsonObject.addProperty(
          "readSessionCreationDuration",
          Duration.between(sessionPrepEndTime, sessionCreationEndTime).toMillis());
      jsonObject.addProperty(
          "readSessionDuration",
          Duration.between(sessionPrepStartTime, sessionCreationEndTime).toMillis());
      log.info("Read session:{}", new Gson().toJson(jsonObject));
      log.info(
          "Received {} partitions from the BigQuery Storage API for"
              + " session {}. Notice that the number of streams in actual may be lower than the"
              + " requested number, depending on the amount parallelism that is reasonable for"
              + " the table and the maximum amount of parallelism allowed by the system.",
          readSession.getStreamsCount(),
          readSession.getName());
    }

    return new ReadSessionResponse(readSession, actualTable);
  }

  public TableInfo getActualTable(
      TableInfo table, ImmutableList<String> requiredColumns, Optional<String> filter) {
    String[] filters = filter.map(Stream::of).orElseGet(Stream::empty).toArray(String[]::new);
    return getActualTable(table, requiredColumns, filters);
  }

  TableInfo getActualTable(
      TableInfo table, ImmutableList<String> requiredColumns, String[] filters) {
    TableDefinition tableDefinition = table.getDefinition();
    TableDefinition.Type tableType = tableDefinition.getType();
    if (TableDefinition.Type.TABLE == tableType
        || TableDefinition.Type.EXTERNAL == tableType
        || TableDefinition.Type.SNAPSHOT == tableType) {
      return table;
    }
    if (isInputTableAView(table)) {
      // get it from the view
      String querySql =
          bigQueryClient.createSql(
              table.getTableId(), requiredColumns, filters, config.getSnapshotTimeMillis());
      log.debug("querySql is {}", querySql);
      return bigQueryClient.materializeViewToTable(
          querySql, table.getTableId(), config.getMaterializationExpirationTimeInMinutes());
    } else {
      // not regular table or a view
      throw new BigQueryConnectorException(
          UNSUPPORTED,
          format(
              "Table type '%s' of table '%s.%s' is not supported",
              tableType, table.getTableId().getDataset(), table.getTableId().getTable()));
    }
  }

  public boolean isInputTableAView(TableInfo table) {
    TableDefinition tableDefinition = table.getDefinition();
    TableDefinition.Type tableType = tableDefinition.getType();

    if (TableDefinition.Type.VIEW == tableType
        || TableDefinition.Type.MATERIALIZED_VIEW == tableType) {
      if (!config.isViewsEnabled()) {
        throw new BigQueryConnectorException(
            UNSUPPORTED,
            format(
                "Views are not enabled. You can enable views by setting '%s' to true. Notice"
                    + " additional cost may occur.",
                config.getViewEnabledParamName()));
      }
      return true;
    }
    return false;
  }

  /**
   * Returns the key of the read session in the read session cache, or empty if the session must not
   * be cached.
   */
  private Optional<ReadSessionCacheKey> createReadSessionCacheKey(
      CreateReadSessionRequest request) {
    if (!config.isReadSessionCachingEnabled() || config.getReadSessionCacheDurationMins() <= 0) {
      return Optional.empty();
    }
    return bigQueryClient
        .getCallerIdentity()
        .map(
            callerIdentity ->
                new ReadSessionCacheKey(
                    callerIdentity, config.getBigQueryStorageGrpcEndpoint(), request));
  }

  // visible for testing
  Cache<ReadSessionCacheKey, CachedEntry<ReadSession>> getReadSessionCache() {
    return readSessionCache;
  }
}
