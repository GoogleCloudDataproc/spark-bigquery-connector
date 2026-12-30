/*
 * Copyright 2025 Google Inc. All Rights Reserved.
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

import static java.nio.charset.StandardCharsets.UTF_8;

import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Dataset;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryCallerIdentity;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.cloud.bigquery.connector.common.BigQueryProxyConfig;
import com.google.cloud.spark.bigquery.v2.BigQueryIdentifier;
import com.google.cloud.spark.bigquery.v2.Spark35BigQueryTable;
import com.google.cloud.spark.bigquery.v2.Spark3Util;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.google.common.util.concurrent.UncheckedExecutionException;
import java.net.URI;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.StreamSupport;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NonEmptyNamespaceException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.TableProvider;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.sources.DataSourceRegister;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BigQueryCatalog implements TableCatalog, SupportsNamespaces {

  private static final Logger DEFAULT_LOGGER = LoggerFactory.getLogger(BigQueryCatalog.class);
  private static final String[] DEFAULT_NAMESPACE = {"default"};
  // Lower case names of the options that hold secrets. Their values are not part of the table
  // cache keys, where the caller identity and the proxy password digest stand in for them.
  private static final ImmutableSet<String> SECRET_OPTIONS =
      ImmutableSet.of(
          "gcpaccesstoken", "gcpaccesstokenproviderconfig", "credentials", "proxypassword");
  private static final SecureRandom SECURE_RANDOM = new SecureRandom();
  // Keyed with a random per JVM key, so that digests of secrets cannot be compared across JVMs.
  private static final HashFunction SECRET_DIGEST = Hashing.hmacSha256(newRandomKey());

  // The caches belong to this catalog instance and are scoped to the caller (see CallerScope), so
  // that tables, clients and dataset lookups are only reused by the same caller. Callers without a
  // known identity, such as those using a custom AccessTokenProvider, bypass them.
  private final Cache<TableCacheKey, Table> identifierToTableCache =
      CacheBuilder.newBuilder().expireAfterWrite(30, TimeUnit.MINUTES).maximumSize(1000).build();
  private final Cache<CallerScope, BigQueryClient> bigQueryClientCache =
      CacheBuilder.newBuilder().expireAfterWrite(30, TimeUnit.MINUTES).maximumSize(1000).build();
  private final Cache<DatasetExistenceKey, Boolean> datasetExistenceCache =
      CacheBuilder.newBuilder().maximumSize(1000).expireAfterWrite(15, TimeUnit.MINUTES).build();
  private final Logger logger;
  private TableProvider tableProvider;
  private SchemaConverters schemaConverters;
  private Map<String, String> options;

  public BigQueryCatalog() {
    this(DEFAULT_LOGGER);
  }

  @VisibleForTesting
  BigQueryCatalog(Logger logger) {
    this.logger = Preconditions.checkNotNull(logger, "logger cannot be null");
  }

  @Override
  public void initialize(String name, CaseInsensitiveStringMap caseInsensitiveStringMap) {
    this.options = ImmutableMap.copyOf(caseInsensitiveStringMap.asCaseSensitiveMap());
    if (logger.isInfoEnabled()) {
      logger.info(
          "Initializing BigQuery table catalog [{}] with options: {}",
          name,
          SparkBigQueryUtil.redactOptions(this.options));
    }

    try {
      tableProvider =
          StreamSupport.stream(ServiceLoader.load(DataSourceRegister.class).spliterator(), false)
              .filter(candidate -> candidate.shortName().equals("bigquery"))
              .map(candidate -> (TableProvider) candidate)
              .findFirst()
              .orElseThrow(
                  () -> new IllegalStateException("Could not find a BigQuery TableProvider"));
      Caller caller = resolveCaller(options, /* tableIsMandatory */ false);
      // Fails fast on a misconfigured catalog. Later calls resolve their own caller, so this client
      // is only reused by calls from the same caller.
      getBigQueryClient(caller);
      schemaConverters = SchemaConverters.from(SchemaConvertersConfiguration.from(caller.config));
      logger.info("BigQuery table catalog [{}] initialized successfully", name);
    } catch (Exception e) {
      this.options = null;
      this.tableProvider = null;
      this.schemaConverters = null;
      logger.error("Failed to initialize BigQuery catalog [{}]", name, e);
      throw new BigQueryConnectorException("Failed to initialize BigQuery catalog: " + name, e);
    }
  }

  @Override
  public String name() {
    return "bigquery";
  }

  @Override
  public String[] defaultNamespace() {
    return DEFAULT_NAMESPACE;
  }

  @Override
  public Identifier[] listTables(String[] namespace) throws NoSuchNamespaceException {
    Preconditions.checkNotNull(namespace, "namespace cannot be null");
    Preconditions.checkArgument(namespace.length == 1, "BigQuery supports only one namespace");
    logger.debug("list tables [{}])", namespace[0]);
    DatasetId datasetId = DatasetId.of(namespace[0]);
    try {
      return StreamSupport.stream(
              getBigQueryClient().listTables(datasetId, TableDefinition.Type.TABLE).spliterator(),
              false)
          .map(com.google.cloud.bigquery.Table::getTableId)
          .map(BigQueryIdentifier::of)
          .toArray(BigQueryIdentifier[]::new);
    } catch (BigQueryException e) {
      if (e.getCause() != null && e.getCause() instanceof GoogleJsonResponseException) {
        GoogleJsonResponseException gsre = (GoogleJsonResponseException) e.getCause();
        if (gsre.getStatusCode() == 404) {
          // the dataset does not exist
          logger.debug("Dataset does not exist", e);
          throw new NoSuchNamespaceException(namespace);
        }
      }
      throw new BigQueryConnectorException(
          "Error listing tables  in " + Arrays.toString(namespace), e);
    }
  }

  @Override
  public Table loadTable(Identifier identifier) throws NoSuchTableException {
    logger.debug("loading table [{}])", format(identifier));
    if (!tableExists(identifier)) {
      throw new NoSuchBigQueryTableException(identifier);
    }
    // TODO: reuse injector
    return loadOrCacheTable(identifier, toLoadProperties(identifier), "Problem loading table ");
  }

  Map<String, String> toLoadProperties(Identifier identifier) {
    ImmutableMap.Builder<String, String> result = ImmutableMap.builder();
    Map<String, String> processedOptions = new java.util.HashMap<>(options);
    if (processedOptions.containsKey("projectId")) {
      processedOptions.put("project", processedOptions.remove("projectId"));
    }
    result.putAll(processedOptions);
    switch (identifier.namespace().length) {
      case 1:
        result.put("dataset", identifier.namespace()[0]);
        break;
      case 2:
        result.put("project", identifier.namespace()[0]);
        result.put("dataset", identifier.namespace()[1]);
        break;
      default:
        throw new IllegalArgumentException(
            "The identifier [" + identifier + "] is not recognized by BigQuery");
    }
    result.put("table", identifier.name());
    return result.buildKeepingLast();
  }

  /**
   * Returns the table created from {@code tableOptions}, reusing the instance cached for the same
   * identifier, caller and options if there is one.
   */
  private Table loadOrCacheTable(
      Identifier identifier, Map<String, String> tableOptions, String errorMessage) {
    Caller caller = resolveCaller(tableOptions, /* tableIsMandatory */ true);
    if (!caller.scope.isPresent()) {
      return createBigQueryTable(tableOptions);
    }
    TableCacheKey key =
        new TableCacheKey(identifier, caller.scope.get(), caller.config, tableOptions);
    return getOrLoad(
        identifierToTableCache,
        key,
        () -> createBigQueryTable(tableOptions),
        errorMessage + identifier);
  }

  @VisibleForTesting
  Table createBigQueryTable(Map<String, String> tableOptions) {
    return Spark3Util.createBigQueryTableInstance(
        Spark35BigQueryTable::new, /* schema */ null, tableOptions);
  }

  @Override
  public void invalidateTable(Identifier identifier) {
    logger.debug("invalidating table [{}])", format(identifier));
    throw new UnsupportedOperationException("Cannot invalidate table in BigQuery");
  }

  @Override
  public boolean tableExists(Identifier identifier) {
    logger.debug("checking existence of table [{}])", format(identifier));
    return getBigQueryClient().tableExists(toTableId(identifier));
  }

  TableInfo loadBigQueryTable(Identifier identifier) {
    return getBigQueryClient().getTable(toTableId(identifier));
  }

  Optional<com.google.api.services.bigquery.model.Table> loadBigQueryRestTable(
      Identifier identifier) {
    return getBigQueryClient().getRestTable(toTableId(identifier));
  }

  @Override
  public Table createTable(
      Identifier identifier,
      StructType structType,
      Transform[] transforms,
      Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    logger.debug("creating table [{}])", format(identifier));
    if (tableExplicitlySet(properties)) {
      logger.debug("Mapping Spark table to BigQuery table)");
      // As the table is mapped to an actual table in BigQuery, we are relying on the BigQuery
      // schema
      return loadOrCacheTable(identifier, properties, "Error creating table ");
    }
    Schema schema = schemaConverters.toBigQuerySchema(structType);
    getBigQueryClient()
        .createTable(
            toTableId(identifier),
            schema,
            BigQueryClient.CreateTableOptions.of(
                Optional.empty(), ImmutableMap.of(), Optional.empty()));
    ImmutableMap.Builder<String, String> getTableProperties =
        ImmutableMap.<String, String>builder().putAll(properties);
    // if the user provided an alternative table we do not want to ignore it
    if (!tableExplicitlySet(properties)) {
      getTableProperties.put("dataset", identifier.namespace()[0]).put("table", identifier.name());
    }
    // TODO: Use the table constructor directly using the catalog's injector
    return tableProvider.getTable(structType, transforms, getTableProperties.buildKeepingLast());
  }

  private static boolean tableExplicitlySet(Map<String, String> properties) {
    if (properties.containsKey("table")) {
      return true;
    }
    if (properties.containsKey("path")) {
      return true;
    }
    return false;
  }

  @Override
  public Table alterTable(Identifier identifier, TableChange... tableChanges)
      throws NoSuchTableException {
    throw new UnsupportedOperationException("Cannot alter table in BigQuery");
  }

  @Override
  public boolean dropTable(Identifier identifier) {
    logger.debug("dropping table [{}])", format(identifier));
    TableId tableId = toTableId(identifier);
    BigQueryClient bigQueryClient = getBigQueryClient();
    if (!bigQueryClient.tableExists(tableId)) {
      return false;
    }
    if (bigQueryClient.deleteTable(tableId)) {
      // The table is gone for every caller, not only for the one that dropped it.
      identifierToTableCache.asMap().keySet().removeIf(key -> key.refersTo(identifier));
      return true;
    }
    return false;
  }

  @Override
  public boolean purgeTable(Identifier ident) throws UnsupportedOperationException {
    throw new UnsupportedOperationException("Cannot purge table in BigQuery");
  }

  @Override
  public void renameTable(Identifier oldIdent, Identifier newIdent)
      throws NoSuchTableException, TableAlreadyExistsException {
    throw new UnsupportedOperationException("Cannot rename table in BigQuery");
  }

  private String format(Identifier identifier) {
    return String.format("%s.%s", Arrays.toString(identifier.namespace()), identifier.name());
  }

  static TableId toTableId(Identifier identifier) {
    if (identifier.namespace().length == 1) {
      return TableId.of(identifier.namespace()[0], identifier.name());
    }
    if (identifier.namespace().length == 2) {
      return TableId.of(identifier.namespace()[0], identifier.namespace()[1], identifier.name());
    }
    throw new IllegalArgumentException(
        "The identifier [" + identifier + "] is not recognized by BigQuery");
  }

  @Override
  public String[][] listNamespaces() throws NoSuchNamespaceException {
    if (options == null) {
      throw new IllegalStateException("BigQuery catalog not properly initialized");
    }
    try {
      return Streams.stream(getBigQueryClient().listDatasets())
          .map(Dataset::getDatasetId)
          .map(this::toNamespace)
          .toArray(String[][]::new);
    } catch (Exception e) {
      logger.error("Error listing namespaces", e);
      throw new BigQueryConnectorException("Failed to list namespaces", e);
    }
  }

  private String[] toNamespace(DatasetId datasetId) {
    return new String[] {datasetId.getDataset()};
  }

  private DatasetId toDatasetId(String[] namespace) {
    switch (namespace.length) {
      case 1:
        return DatasetId.of(namespace[0]);
      case 2:
        return DatasetId.of(namespace[0], namespace[1]);
      default:
        throw new IllegalArgumentException(
            "The identifier [" + Arrays.toString(namespace) + "] is not recognized by BigQuery");
    }
  }

  // based on JDBCTableCatalog.listNamespaces(namespace)
  @Override
  public String[][] listNamespaces(String[] namespace) throws NoSuchNamespaceException {
    switch (namespace.length) {
      case 0:
        return listNamespaces();
      case 1:
        if (namespaceExists(namespace)) {
          return new String[0][];
        }
    }
    // unsupported case
    throw new NoSuchNamespaceException(namespace);
  }

  @Override
  public boolean namespaceExists(String[] namespace) {
    DatasetId datasetId = toDatasetId(namespace);
    Caller caller = resolveCaller(options, /* tableIsMandatory */ false);
    if (!caller.scope.isPresent()) {
      return getBigQueryClient(caller).datasetExists(datasetId);
    }
    return getOrLoad(
        datasetExistenceCache,
        new DatasetExistenceKey(caller.scope.get(), namespace),
        () -> getBigQueryClient(caller).datasetExists(datasetId),
        "Error checking the existence of dataset " + datasetId);
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(String[] namespace)
      throws NoSuchNamespaceException {
    DatasetInfo dataset = getBigQueryClient().getDataset(toDatasetId(namespace));
    ImmutableMap.Builder<String, String> result = ImmutableMap.builder();
    result.put("bigquery_location", dataset.getLocation());
    result.put("creationTime", dataset.getCreationTime().toString());
    Optional.ofNullable(dataset.getDescription())
        .ifPresent(description -> result.put("comment", description));
    return result.build();
  }

  @Override
  public void createNamespace(String[] namespace, Map<String, String> metadata)
      throws NamespaceAlreadyExistsException {
    Preconditions.checkArgument(
        namespace.length == 1, "BigQuery does not support nested namespaces");
    if (namespaceExists(namespace)) {
      throw new NamespaceAlreadyExistsException(namespace);
    }
    DatasetId datasetId = DatasetId.of(namespace[0]);
    try {
      getBigQueryClient().createDataset(datasetId, metadata);
    } finally {
      invalidateDatasetExistence(datasetId);
    }
  }

  @Override
  public void alterNamespace(String[] namespace, NamespaceChange... changes)
      throws NoSuchNamespaceException {}

  @Override
  public boolean dropNamespace(String[] namespace, boolean cascade)
      throws NoSuchNamespaceException, NonEmptyNamespaceException {
    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException(namespace);
    }
    if (!cascade && listTables(namespace).length > 0) {
      throw new NonEmptyNamespaceException(namespace);
    }
    DatasetId datasetId = toDatasetId(namespace);
    try {
      return getBigQueryClient().deleteDataset(datasetId, cascade);
    } finally {
      invalidateDatasetExistence(datasetId);
      if (cascade) {
        invalidateTablesInDataset(datasetId);
      }
    }
  }

  private void invalidateTablesInDataset(DatasetId datasetId) {
    identifierToTableCache
        .asMap()
        .keySet()
        .removeIf(key -> key.isInDataset(datasetId.getDataset()));
  }

  /**
   * Forgets whether the dataset exists, for every caller and for every namespace that may name it.
   */
  private void invalidateDatasetExistence(DatasetId datasetId) {
    datasetExistenceCache
        .asMap()
        .keySet()
        .removeIf(key -> key.datasetName().equals(datasetId.getDataset()));
  }

  /** Returns a client for the current caller, created from the catalog options. */
  private BigQueryClient getBigQueryClient() {
    return getBigQueryClient(resolveCaller(options, /* tableIsMandatory */ false));
  }

  private BigQueryClient getBigQueryClient(Caller caller) {
    if (!caller.scope.isPresent()) {
      return createBigQueryClient(caller.session, caller.config);
    }
    return getOrLoad(
        bigQueryClientCache,
        caller.scope.get(),
        () -> createBigQueryClient(caller.session, caller.config),
        "Failed to create a BigQuery client");
  }

  @VisibleForTesting
  BigQueryClient createBigQueryClient(SparkSession session, SparkBigQueryConfig config) {
    return new InjectorBuilder()
        .withSpark(session)
        .withOptions(options)
        .withTableIsMandatory(false)
        .withConfig(config)
        .build()
        .getInstance(BigQueryClient.class);
  }

  /**
   * Resolves the configuration of the current caller: {@code effectiveOptions} combined with the
   * configuration of the active SparkSession and the current Hadoop user.
   */
  private Caller resolveCaller(Map<String, String> effectiveOptions, boolean tableIsMandatory) {
    SparkSession session = SparkSession.active();
    SparkBigQueryConfig config =
        SparkBigQueryConfig.from(
            effectiveOptions,
            ImmutableMap.of(),
            DataSourceVersion.V2,
            session,
            Optional.empty(),
            tableIsMandatory);
    Optional<CallerScope> scope =
        BigQueryCallerIdentity.fromConfig(config, Optional.empty(), Optional.empty())
            .map(identity -> new CallerScope(identity, session, config));
    return new Caller(session, config, scope);
  }

  private static <K, V> V getOrLoad(
      Cache<K, V> cache, K key, Callable<? extends V> loader, String errorMessage) {
    try {
      return cache.get(key, loader);
    } catch (ExecutionException | UncheckedExecutionException e) {
      Throwable cause = e.getCause();
      if (cause != null) {
        Throwables.throwIfUnchecked(cause);
      }
      throw new BigQueryConnectorException(errorMessage, cause != null ? cause : e);
    }
  }

  private static boolean isSecretOption(String key) {
    String lowerCaseKey = key.toLowerCase(Locale.ROOT);
    // Also matches prefixed keys, such as spark.datasource.bigquery.gcpAccessToken.
    return SECRET_OPTIONS.stream()
        .anyMatch(secret -> lowerCaseKey.equals(secret) || lowerCaseKey.endsWith("." + secret));
  }

  private static byte[] newRandomKey() {
    byte[] key = new byte[32];
    SECURE_RANDOM.nextBytes(key);
    return key;
  }

  /** The session and configuration resolved for the current caller, and its cache scope. */
  private static final class Caller {
    final SparkSession session;
    final SparkBigQueryConfig config;
    // Empty when the credentials cannot be told apart from those of other callers.
    final Optional<CallerScope> scope;

    Caller(SparkSession session, SparkBigQueryConfig config, Optional<CallerScope> scope) {
      this.session = session;
      this.config = config;
      this.scope = scope;
    }
  }

  /**
   * Who a catalog operation runs as and where its requests go: the identity of the credentials, the
   * Hadoop user they were resolved for, the SparkSession, the cache expiration time of materialized
   * query results, and the settings that choose the billing and default project, the location, the
   * endpoints and the proxy. Cached state is only reused within an equal scope.
   */
  private static final class CallerScope {
    private final BigQueryCallerIdentity identity;
    // The user is part of the scope even when it does not change the credentials, so that cached
    // state is never shared between Hadoop users.
    private final String userName;
    private final ImmutableSet<String> userGroups;
    // Cached tables keep the session they were created in, and read its configuration on every
    // scan. Sessions are compared by reference, as SparkSession.sessionUUID() is not part of the
    // Spark 4 API. Like the cached clients and tables, which reference their session anyway, this
    // keeps a session reachable only until its cache entries are evicted.
    private final SparkSession session;
    // BigQueryClient applies the TTL it was created with to the materialized query results.
    private final int cacheExpirationTimeInMinutes;
    private final String parentProjectId;
    private final Optional<String> catalogProjectId;
    private final Optional<String> catalogLocation;
    private final boolean useParentProjectForMetadataOperations;
    private final Optional<String> materializationProject;
    private final Optional<String> materializationDataset;
    private final boolean viewsEnabled;
    private final Optional<String> bigQueryHttpEndpoint;
    private final Optional<String> bigQueryStorageGrpcEndpoint;
    private final Optional<URI> proxyUri;
    private final Optional<String> proxyUsername;
    private final Optional<String> proxyPasswordDigest;

    CallerScope(BigQueryCallerIdentity identity, SparkSession session, SparkBigQueryConfig config) {
      this.identity = identity;
      this.userName = config.getLoggedInUserName();
      this.userGroups =
          config.getLoggedInUserGroups() == null
              ? ImmutableSet.of()
              : ImmutableSet.copyOf(config.getLoggedInUserGroups());
      this.session = session;
      this.cacheExpirationTimeInMinutes = config.getCacheExpirationTimeInMinutes();
      this.parentProjectId = config.getParentProjectId();
      this.catalogProjectId = config.getCatalogProjectId();
      this.catalogLocation = config.getCatalogLocation();
      this.useParentProjectForMetadataOperations = config.useParentProjectForMetadataOperations();
      this.materializationProject = config.getMaterializationProject();
      this.materializationDataset = config.getMaterializationDataset();
      this.viewsEnabled = config.isViewsEnabled();
      this.bigQueryHttpEndpoint = config.getBigQueryHttpEndpoint();
      this.bigQueryStorageGrpcEndpoint = config.getBigQueryStorageGrpcEndpoint();
      BigQueryProxyConfig proxyConfig = config.getBigQueryProxyConfig();
      this.proxyUri = proxyConfig.getProxyUri();
      this.proxyUsername = proxyConfig.getProxyUsername();
      this.proxyPasswordDigest =
          proxyConfig
              .getProxyPassword()
              .map(password -> SECRET_DIGEST.hashString(password, UTF_8).toString());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CallerScope)) {
        return false;
      }
      CallerScope that = (CallerScope) o;
      return identity.equals(that.identity)
          && Objects.equals(userName, that.userName)
          && userGroups.equals(that.userGroups)
          && session == that.session
          && cacheExpirationTimeInMinutes == that.cacheExpirationTimeInMinutes
          && Objects.equals(parentProjectId, that.parentProjectId)
          && catalogProjectId.equals(that.catalogProjectId)
          && catalogLocation.equals(that.catalogLocation)
          && useParentProjectForMetadataOperations == that.useParentProjectForMetadataOperations
          && materializationProject.equals(that.materializationProject)
          && materializationDataset.equals(that.materializationDataset)
          && viewsEnabled == that.viewsEnabled
          && bigQueryHttpEndpoint.equals(that.bigQueryHttpEndpoint)
          && bigQueryStorageGrpcEndpoint.equals(that.bigQueryStorageGrpcEndpoint)
          && proxyUri.equals(that.proxyUri)
          && proxyUsername.equals(that.proxyUsername)
          && proxyPasswordDigest.equals(that.proxyPasswordDigest);
    }

    @Override
    public int hashCode() {
      return Objects.hash(
          identity,
          userName,
          userGroups,
          System.identityHashCode(session),
          cacheExpirationTimeInMinutes,
          parentProjectId,
          catalogProjectId,
          catalogLocation,
          useParentProjectForMetadataOperations,
          materializationProject,
          materializationDataset,
          viewsEnabled,
          bigQueryHttpEndpoint,
          bigQueryStorageGrpcEndpoint,
          proxyUri,
          proxyUsername,
          proxyPasswordDigest);
    }
  }

  /** A table for one identifier, as created for one caller from one set of table options. */
  private static final class TableCacheKey {
    private final ImmutableList<String> namespace;
    private final String name;
    private final CallerScope scope;
    // The table the options resolve to, which may also depend on the Hadoop configuration.
    private final TableId tableId;
    // The secrets in the options are represented by the scope.
    private final ImmutableMap<String, String> optionsWithoutSecrets;

    TableCacheKey(
        Identifier identifier,
        CallerScope scope,
        SparkBigQueryConfig config,
        Map<String, String> tableOptions) {
      this.namespace = ImmutableList.copyOf(identifier.namespace());
      this.name = identifier.name();
      this.scope = scope;
      this.tableId = config.getTableId();
      ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
      tableOptions.forEach(
          (key, value) -> {
            if (!isSecretOption(key)) {
              builder.put(key, value);
            }
          });
      this.optionsWithoutSecrets = builder.build();
    }

    boolean refersTo(Identifier identifier) {
      return name.equals(identifier.name())
          && namespace.equals(Arrays.asList(identifier.namespace()));
    }

    boolean isInDataset(String datasetName) {
      return (!namespace.isEmpty() && namespace.get(namespace.size() - 1).equals(datasetName))
          || (tableId != null && datasetName.equals(tableId.getDataset()));
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof TableCacheKey)) {
        return false;
      }
      TableCacheKey that = (TableCacheKey) o;
      return namespace.equals(that.namespace)
          && name.equals(that.name)
          && scope.equals(that.scope)
          && Objects.equals(tableId, that.tableId)
          && optionsWithoutSecrets.equals(that.optionsWithoutSecrets);
    }

    @Override
    public int hashCode() {
      return Objects.hash(namespace, name, scope, tableId, optionsWithoutSecrets);
    }
  }

  /** Whether a dataset exists, as seen by one caller. */
  private static final class DatasetExistenceKey {
    private final CallerScope scope;
    private final ImmutableList<String> namespace;

    DatasetExistenceKey(CallerScope scope, String[] namespace) {
      this.scope = scope;
      this.namespace = ImmutableList.copyOf(namespace);
    }

    String datasetName() {
      return namespace.get(namespace.size() - 1);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof DatasetExistenceKey)) {
        return false;
      }
      DatasetExistenceKey that = (DatasetExistenceKey) o;
      return scope.equals(that.scope) && namespace.equals(that.namespace);
    }

    @Override
    public int hashCode() {
      return Objects.hash(scope, namespace);
    }
  }
}
