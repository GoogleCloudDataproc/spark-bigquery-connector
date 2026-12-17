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
package com.google.cloud.spark.bigquery;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.security.PrivilegedExceptionAction;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.Logger;

public class BigQueryCatalogTest {

  private static final String INIT_LOG_MESSAGE =
      "Initializing BigQuery table catalog [{}] with options: {}";
  private static final String CONF_PREFIX = "spark.datasource.bigquery.";
  private static final ImmutableMap<String, String> OPTIONS =
      ImmutableMap.of("parentProject", "billing-project", "gcpAccessToken", "catalog-token");
  private static final String[] NAMESPACE = {"dataset"};
  private static final Identifier IDENTIFIER = Identifier.of(NAMESPACE, "table");
  private static final Identifier OTHER_IDENTIFIER = Identifier.of(NAMESPACE, "other_table");

  private static SparkSession spark;
  private static UserGroupInformation alice;
  private static UserGroupInformation bob;

  @BeforeClass
  public static void setUp() {
    spark =
        SparkSession.builder()
            .master("local[1]")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .getOrCreate();
    alice = UserGroupInformation.createUserForTesting("alice", new String[] {"analysts"});
    bob = UserGroupInformation.createUserForTesting("bob", new String[] {"analysts"});
  }

  @AfterClass
  public static void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  @After
  public void resetSessionConf() {
    for (String key :
        ImmutableList.of(
            "gcpAccessToken",
            "parentProject",
            "materializationDataset",
            "bigQueryHttpEndpoint",
            "proxyAddress",
            "proxyUsername",
            "proxyPassword",
            "cacheExpirationTimeInMinutes")) {
      spark.conf().unset(CONF_PREFIX + key);
    }
  }

  @Test
  public void testInitializeRedactsSensitiveOptionsAndPreservesRealOptions() {
    Logger mockLogger = mock(Logger.class);
    when(mockLogger.isInfoEnabled()).thenReturn(true);
    AtomicReference<SparkBigQueryConfig> capturedConfig = new AtomicReference<>();

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          BigQueryClient createBigQueryClient(SparkSession session, SparkBigQueryConfig config) {
            capturedConfig.set(config);
            return mock(BigQueryClient.class);
          }
        };

    Map<String, String> rawOptions = new LinkedHashMap<>();
    rawOptions.put("projectId", "my-project");
    rawOptions.put("bigquery_location", "US");
    rawOptions.put("credentials", "super-secret-sa-key");
    rawOptions.put("gcpAccessToken", "dummy-super-secret-token");
    rawOptions.put("proxyAddress", "http://proxy.example.com:8080");
    rawOptions.put("proxyUsername", "proxy-user");
    rawOptions.put("proxyPassword", "super-secret-proxy-password");
    rawOptions.put("gcpAccessTokenProviderConfig", "super-secret-provider-config");

    catalog.initialize("bq_catalog", new CaseInsensitiveStringMap(rawOptions));

    ArgumentCaptor<Object> loggedOptionsCaptor = ArgumentCaptor.forClass(Object.class);
    verify(mockLogger).info(eq(INIT_LOG_MESSAGE), eq("bq_catalog"), loggedOptionsCaptor.capture());

    @SuppressWarnings("unchecked")
    Map<String, String> loggedOptions = (Map<String, String>) loggedOptionsCaptor.getValue();
    assertThat(loggedOptions)
        .containsExactly(
            "projectId",
            "my-project",
            "bigquery_location",
            "US",
            "credentials",
            SparkBigQueryUtil.REDACTED_VALUE,
            "gcpAccessToken",
            SparkBigQueryUtil.REDACTED_VALUE,
            "proxyAddress",
            "http://proxy.example.com:8080",
            "proxyUsername",
            "proxy-user",
            "proxyPassword",
            SparkBigQueryUtil.REDACTED_VALUE,
            "gcpAccessTokenProviderConfig",
            SparkBigQueryUtil.REDACTED_VALUE);
    String loggedString = loggedOptions.toString();
    assertThat(loggedString).doesNotContain("super-secret-sa-key");
    assertThat(loggedString).doesNotContain("dummy-super-secret-token");
    assertThat(loggedString).doesNotContain("super-secret-proxy-password");
    assertThat(loggedString).doesNotContain("super-secret-provider-config");

    // Unredacted options must still be passed to config resolution and retained for loadTable.
    assertThat(capturedConfig.get().getCredentialsKey()).hasValue("super-secret-sa-key");
    assertThat(capturedConfig.get().getAccessToken()).hasValue("dummy-super-secret-token");
    assertThat(capturedConfig.get().getAccessTokenProviderConfig())
        .hasValue("super-secret-provider-config");
    assertThat(capturedConfig.get().getBigQueryProxyConfig().getProxyPassword())
        .hasValue("super-secret-proxy-password");
    Map<String, String> loadProperties =
        catalog.toLoadProperties(Identifier.of(new String[] {"my_dataset"}, "my_table"));
    assertThat(loadProperties.get("project")).isEqualTo("my-project");
    assertThat(loadProperties.get("dataset")).isEqualTo("my_dataset");
    assertThat(loadProperties.get("table")).isEqualTo("my_table");
    assertThat(loadProperties.get("credentials")).isEqualTo("super-secret-sa-key");
    assertThat(loadProperties.get("gcpAccessToken")).isEqualTo("dummy-super-secret-token");
    assertThat(loadProperties.get("proxyPassword")).isEqualTo("super-secret-proxy-password");
    assertThat(loadProperties.get("gcpAccessTokenProviderConfig"))
        .isEqualTo("super-secret-provider-config");
  }

  @Test
  public void testInitializeRedactsCaseInsensitiveAndPrefixedOptions() {
    Logger mockLogger = mock(Logger.class);
    when(mockLogger.isInfoEnabled()).thenReturn(true);

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          BigQueryClient createBigQueryClient(SparkSession session, SparkBigQueryConfig config) {
            return mock(BigQueryClient.class);
          }
        };

    Map<String, String> rawOptions = new LinkedHashMap<>();
    rawOptions.put("CREDENTIALS", "secret-upper-cred");
    rawOptions.put("GcpAccessToken", "secret-mixed-token");
    rawOptions.put("proxyUsername", "proxy-user");
    rawOptions.put("PROXYPASSWORD", "secret-upper-pass");
    rawOptions.put("gcpaccesstokenproviderconfig", "secret-lower-config");
    rawOptions.put("spark.datasource.bigquery.credentials", "secret-prefixed-cred");
    rawOptions.put("fs.gs.proxy.password", "secret-gcs-pass");
    rawOptions.put("fs.gs.proxy.address", "http://user:secret-uri-pass@proxy.example.com:8080");
    rawOptions.put("proxyAddress", "http://proxy.example.com:8080");
    rawOptions.put("credentialsFile", "/etc/keys/sa.json");

    catalog.initialize("bq_catalog", new CaseInsensitiveStringMap(rawOptions));

    ArgumentCaptor<Object> loggedOptionsCaptor = ArgumentCaptor.forClass(Object.class);
    verify(mockLogger).info(eq(INIT_LOG_MESSAGE), eq("bq_catalog"), loggedOptionsCaptor.capture());

    @SuppressWarnings("unchecked")
    Map<String, String> loggedOptions = (Map<String, String>) loggedOptionsCaptor.getValue();
    assertThat(loggedOptions)
        .containsExactly(
            "CREDENTIALS",
            SparkBigQueryUtil.REDACTED_VALUE,
            "GcpAccessToken",
            SparkBigQueryUtil.REDACTED_VALUE,
            "proxyUsername",
            "proxy-user",
            "PROXYPASSWORD",
            SparkBigQueryUtil.REDACTED_VALUE,
            "gcpaccesstokenproviderconfig",
            SparkBigQueryUtil.REDACTED_VALUE,
            "spark.datasource.bigquery.credentials",
            SparkBigQueryUtil.REDACTED_VALUE,
            "fs.gs.proxy.password",
            SparkBigQueryUtil.REDACTED_VALUE,
            "fs.gs.proxy.address",
            SparkBigQueryUtil.REDACTED_VALUE,
            "proxyAddress",
            "http://proxy.example.com:8080",
            "credentialsFile",
            "/etc/keys/sa.json");
    assertThat(loggedOptions.toString()).doesNotContain("secret-");
  }

  @Test
  public void testInitializeSkipsRedactionLogWhenInfoDisabled() {
    Logger mockLogger = mock(Logger.class);
    when(mockLogger.isInfoEnabled()).thenReturn(false);

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          BigQueryClient createBigQueryClient(SparkSession session, SparkBigQueryConfig config) {
            return mock(BigQueryClient.class);
          }
        };

    Map<String, String> rawOptions = new LinkedHashMap<>();
    rawOptions.put("credentials", "secret-sa-key");
    catalog.initialize("bq_catalog", new CaseInsensitiveStringMap(rawOptions));

    verify(mockLogger, never()).info(eq(INIT_LOG_MESSAGE), any(), any());
  }

  @Test
  public void testInitializeRedactsOptionsEvenWhenInitializationFails() {
    Logger mockLogger = mock(Logger.class);
    when(mockLogger.isInfoEnabled()).thenReturn(true);
    RuntimeException failure = new IllegalStateException("client failure");

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          BigQueryClient createBigQueryClient(SparkSession session, SparkBigQueryConfig config) {
            throw failure;
          }
        };

    Map<String, String> rawOptions = new LinkedHashMap<>();
    rawOptions.put("projectId", "my-project");
    rawOptions.put("credentials", "secret-sa-key");
    rawOptions.put("proxyAddress", "http://proxy.example.com:8080");
    rawOptions.put("proxyUsername", "proxy-user");
    rawOptions.put("proxyPassword", "secret-proxy-pass");

    BigQueryConnectorException thrown =
        assertThrows(
            BigQueryConnectorException.class,
            () -> catalog.initialize("bq_catalog", new CaseInsensitiveStringMap(rawOptions)));

    assertThat(thrown).hasCauseThat().isSameInstanceAs(failure);
    ArgumentCaptor<Object> loggedOptionsCaptor = ArgumentCaptor.forClass(Object.class);
    verify(mockLogger).info(eq(INIT_LOG_MESSAGE), eq("bq_catalog"), loggedOptionsCaptor.capture());
    assertThat(loggedOptionsCaptor.getValue().toString()).doesNotContain("secret-");
    verify(mockLogger).error("Failed to initialize BigQuery catalog [{}]", "bq_catalog", failure);
  }

  @Test
  public void testConstructors() {
    BigQueryCatalog defaultCatalog = new BigQueryCatalog();
    assertThat(defaultCatalog.name()).isEqualTo("bigquery");
    assertThrows(NullPointerException.class, () -> new BigQueryCatalog(null));
  }

  @Test
  public void initializeFailsFastWhenTheClientCannotBeCreated() {
    TestCatalog catalog = new TestCatalog();
    catalog.clientCreationFailure = new IllegalStateException("no credentials");

    BigQueryConnectorException e =
        assertThrows(
            BigQueryConnectorException.class,
            () -> catalog.initialize("bigquery", new CaseInsensitiveStringMap(OPTIONS)));

    assertThat(e).hasCauseThat().hasMessageThat().isEqualTo("no credentials");
  }

  @Test
  public void initializeFailsFastOnInvalidOptions() {
    TestCatalog catalog = new TestCatalog();

    assertThrows(
        BigQueryConnectorException.class,
        () ->
            catalog.initialize(
                "bigquery",
                new CaseInsensitiveStringMap(
                    ImmutableMap.<String, String>builder()
                        .putAll(OPTIONS)
                        .put("readSessionCacheDurationMins", "0")
                        .build())));
    assertThat(catalog.clients).isEmpty();
  }

  @Test
  public void sameCallerReusesClientTableAndDatasetExistence() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);

    assertThat(catalog.tableExists(IDENTIFIER)).isTrue();
    Table table = catalog.loadTable(IDENTIFIER);
    assertThat(catalog.loadTable(IDENTIFIER)).isSameInstanceAs(table);
    // Equal namespaces in different arrays share the cached result.
    assertThat(catalog.namespaceExists(new String[] {"dataset"})).isTrue();
    assertThat(catalog.namespaceExists(new String[] {"dataset"})).isTrue();

    // The client created by initialize() is reused by later calls of the same caller.
    assertThat(catalog.clients).hasSize(1);
    assertThat(catalog.tables).containsExactly(table);
    verify(catalog.clients.get(0), times(3)).tableExists(TableId.of("dataset", "table"));
    verify(catalog.clients.get(0), times(1)).datasetExists(DatasetId.of("dataset"));
  }

  @Test
  public void differentUsersDoNotShareClientsTablesOrDatasetExistence() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);

    Table aliceTable = runAs(alice, () -> catalog.loadTable(IDENTIFIER));
    Table bobTable = runAs(bob, () -> catalog.loadTable(IDENTIFIER));
    assertThat(runAs(alice, () -> catalog.namespaceExists(NAMESPACE))).isTrue();
    assertThat(runAs(bob, () -> catalog.namespaceExists(NAMESPACE))).isTrue();
    // Each user keeps reusing its own client and table.
    assertThat(runAs(alice, () -> catalog.loadTable(IDENTIFIER))).isSameInstanceAs(aliceTable);
    assertThat(runAs(bob, () -> catalog.loadTable(IDENTIFIER))).isSameInstanceAs(bobTable);

    assertThat(bobTable).isNotSameInstanceAs(aliceTable);
    assertThat(catalog.tables).containsExactly(aliceTable, bobTable);
    assertThat(catalog.clientUsers).containsExactly(currentUser(), "alice", "bob").inOrder();
    BigQueryClient aliceClient = catalog.clients.get(1);
    BigQueryClient bobClient = catalog.clients.get(2);
    verify(aliceClient, times(2)).tableExists(any());
    verify(bobClient, times(2)).tableExists(any());
    verify(aliceClient).datasetExists(any());
    verify(bobClient).datasetExists(any());
  }

  @Test
  public void everyOperationUsesTheClientOfTheCurrentUser() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);

    for (UserGroupInformation user : ImmutableList.of(alice, bob)) {
      runAs(
          user,
          () -> {
            catalog.listTables(NAMESPACE);
            catalog.tableExists(IDENTIFIER);
            catalog.loadBigQueryTable(IDENTIFIER);
            catalog.loadBigQueryRestTable(IDENTIFIER);
            catalog.dropTable(IDENTIFIER);
            catalog.listNamespaces();
            catalog.namespaceExists(NAMESPACE);
            catalog.loadNamespaceMetadata(NAMESPACE);
            catalog.dropNamespace(NAMESPACE, /* cascade */ true);
            catalog.createNamespace(NAMESPACE, ImmutableMap.of());
            return null;
          });
    }

    assertThat(catalog.clientUsers).containsExactly(currentUser(), "alice", "bob").inOrder();
    verifyNoInteractions(catalog.clients.get(0));
    for (BigQueryClient client : catalog.clients.subList(1, 3)) {
      verify(client).listTables(any(), any());
      verify(client, times(2)).tableExists(any());
      verify(client).getTable(any());
      verify(client).getRestTable(any());
      verify(client).deleteTable(any());
      verify(client).listDatasets();
      verify(client, atLeastOnce()).datasetExists(any());
      verify(client).getDataset(any());
      verify(client).deleteDataset(any(), anyBoolean());
      verify(client).createDataset(any(), any());
    }
  }

  @Test
  public void createTableWithSchemaUsesTheClientOfTheCurrentUser() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);
    catalog.tableCreationFailure = new IllegalStateException("stop after creating the table");
    StructType schema = new StructType().add("name", DataTypes.StringType);

    for (UserGroupInformation user : ImmutableList.of(alice, bob)) {
      IllegalStateException e =
          assertThrows(
              IllegalStateException.class,
              () ->
                  runAs(
                      user,
                      () ->
                          catalog.createTable(
                              IDENTIFIER, schema, new Transform[0], ImmutableMap.of())));
      assertThat(e).hasMessageThat().isEqualTo("stop after creating the table");
    }

    assertThat(catalog.clientUsers).containsExactly(currentUser(), "alice", "bob").inOrder();
    verify(catalog.clients.get(0), never()).createTable(any(), any(), any());
    verify(catalog.clients.get(1)).createTable(any(), any(), any());
    verify(catalog.clients.get(2)).createTable(any(), any(), any());
  }

  @Test
  public void sessionCredentialsAreResolvedOnEveryCall() throws Exception {
    TestCatalog catalog = initializedCatalog(ImmutableMap.of("parentProject", "billing-project"));
    spark.conf().set(CONF_PREFIX + "gcpAccessToken", "token-a");
    Table tableA = catalog.loadTable(IDENTIFIER);
    spark.conf().set(CONF_PREFIX + "gcpAccessToken", "token-b");
    Table tableB = catalog.loadTable(IDENTIFIER);
    spark.conf().set(CONF_PREFIX + "gcpAccessToken", "token-a");

    assertThat(catalog.loadTable(IDENTIFIER)).isSameInstanceAs(tableA);
    assertThat(tableB).isNotSameInstanceAs(tableA);
    // initialize() ran without a session token, then one client per token.
    assertThat(catalog.clients).hasSize(3);
  }

  @Test
  public void routingChangesInTheSessionAreNotShared() throws Exception {
    // The catalog options take precedence over the session configuration, so the parent project
    // is only set in the session here.
    spark.conf().set(CONF_PREFIX + "parentProject", "billing-project");
    TestCatalog catalog = initializedCatalog(ImmutableMap.of("gcpAccessToken", "catalog-token"));
    Table initial = catalog.loadTable(IDENTIFIER);

    spark.conf().set(CONF_PREFIX + "parentProject", "other-billing-project");
    Table otherParent = catalog.loadTable(IDENTIFIER);
    spark.conf().set(CONF_PREFIX + "parentProject", "billing-project");
    spark.conf().set(CONF_PREFIX + "materializationDataset", "other_dataset");
    Table otherMaterialization = catalog.loadTable(IDENTIFIER);
    spark.conf().unset(CONF_PREFIX + "materializationDataset");
    spark.conf().set(CONF_PREFIX + "bigQueryHttpEndpoint", "https://bigquery.example.com");
    Table otherEndpoint = catalog.loadTable(IDENTIFIER);
    spark.conf().unset(CONF_PREFIX + "bigQueryHttpEndpoint");
    spark.conf().set(CONF_PREFIX + "proxyAddress", "http://proxy.example.com:3128");
    spark.conf().set(CONF_PREFIX + "proxyUsername", "proxy-user");
    spark.conf().set(CONF_PREFIX + "proxyPassword", "proxy-password-1");
    Table proxy1 = catalog.loadTable(IDENTIFIER);
    spark.conf().set(CONF_PREFIX + "proxyPassword", "proxy-password-2");
    Table proxy2 = catalog.loadTable(IDENTIFIER);
    spark.conf().unset(CONF_PREFIX + "proxyAddress");
    spark.conf().unset(CONF_PREFIX + "proxyUsername");
    spark.conf().unset(CONF_PREFIX + "proxyPassword");
    // The client applies the TTL it was created with to materialized query results.
    spark.conf().set(CONF_PREFIX + "cacheExpirationTimeInMinutes", "0");
    Table noResultCaching = catalog.loadTable(IDENTIFIER);
    spark.conf().unset(CONF_PREFIX + "cacheExpirationTimeInMinutes");

    assertThat(catalog.loadTable(IDENTIFIER)).isSameInstanceAs(initial);
    assertThat(catalog.tables)
        .containsExactly(
            initial,
            otherParent,
            otherMaterialization,
            otherEndpoint,
            proxy1,
            proxy2,
            noResultCaching);
    assertThat(catalog.clients).hasSize(7);
  }

  @Test
  public void sessionsDoNotShareTablesClientsOrDatasetExistence() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);
    Table table = catalog.loadTable(IDENTIFIER);
    assertThat(catalog.namespaceExists(NAMESPACE)).isTrue();

    SparkSession otherSession = spark.newSession();
    SparkSession.setActiveSession(otherSession);
    Table otherSessionTable;
    try {
      otherSessionTable = catalog.loadTable(IDENTIFIER);
      assertThat(catalog.loadTable(IDENTIFIER)).isSameInstanceAs(otherSessionTable);
      assertThat(catalog.namespaceExists(NAMESPACE)).isTrue();
    } finally {
      SparkSession.setActiveSession(spark);
    }

    assertThat(otherSessionTable).isNotSameInstanceAs(table);
    assertThat(catalog.loadTable(IDENTIFIER)).isSameInstanceAs(table);
    assertThat(catalog.clientSessions).containsExactly(spark, otherSession).inOrder();
    verify(catalog.clients.get(0)).datasetExists(any());
    verify(catalog.clients.get(1)).datasetExists(any());
  }

  @Test
  public void catalogInstancesDoNotShareTablesClientsOrDatasetExistence() throws Exception {
    TestCatalog catalog1 = initializedCatalog(OPTIONS);
    TestCatalog catalog2 = initializedCatalog(OPTIONS);
    TestCatalog catalog3 =
        initializedCatalog(
            ImmutableMap.<String, String>builder()
                .putAll(OPTIONS)
                .put("projectId", "other-project")
                .build());

    for (TestCatalog catalog : ImmutableList.of(catalog1, catalog2, catalog3)) {
      Table table = catalog.loadTable(IDENTIFIER);
      assertThat(catalog.namespaceExists(NAMESPACE)).isTrue();

      assertThat(catalog.tables).containsExactly(table);
      assertThat(catalog.clients).hasSize(1);
      verify(catalog.clients.get(0)).datasetExists(any());
    }
    assertThat(catalog3.tableOptions.get(0)).containsEntry("project", "other-project");
  }

  @Test
  public void createTableForAnExistingTableIsScopedByItsOptions() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);
    StructType schema = new StructType();
    Map<String, String> properties =
        ImmutableMap.of(
            "table", "project.dataset.table",
            "parentProject", "billing-project",
            "gcpAccessToken", "token-a");

    Table table = catalog.createTable(IDENTIFIER, schema, new Transform[0], properties);
    Table sameTable = catalog.createTable(IDENTIFIER, schema, new Transform[0], properties);
    Table otherToken =
        catalog.createTable(
            IDENTIFIER,
            schema,
            new Transform[0],
            ImmutableMap.<String, String>builder()
                .putAll(properties)
                .put("gcpAccessToken", "token-b")
                .buildKeepingLast());
    Table otherTable =
        catalog.createTable(
            IDENTIFIER,
            schema,
            new Transform[0],
            ImmutableMap.<String, String>builder()
                .putAll(properties)
                .put("table", "project.dataset.other_table")
                .buildKeepingLast());
    Table otherUser =
        runAs(alice, () -> catalog.createTable(IDENTIFIER, schema, new Transform[0], properties));

    assertThat(sameTable).isSameInstanceAs(table);
    assertThat(catalog.tables).containsExactly(table, otherToken, otherTable, otherUser);
    assertThat(catalog.tableOptions.get(0)).isEqualTo(properties);
  }

  @Test
  public void dropTableEvictsTheTableForEveryCaller() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);
    Table aliceTable = runAs(alice, () -> catalog.loadTable(IDENTIFIER));
    Table bobTable = runAs(bob, () -> catalog.loadTable(IDENTIFIER));
    Table otherTable = runAs(bob, () -> catalog.loadTable(OTHER_IDENTIFIER));

    assertThat(runAs(alice, () -> catalog.dropTable(IDENTIFIER))).isTrue();

    assertThat(runAs(alice, () -> catalog.loadTable(IDENTIFIER))).isNotSameInstanceAs(aliceTable);
    assertThat(runAs(bob, () -> catalog.loadTable(IDENTIFIER))).isNotSameInstanceAs(bobTable);
    assertThat(runAs(bob, () -> catalog.loadTable(OTHER_IDENTIFIER))).isSameInstanceAs(otherTable);
    assertThat(catalog.tables).hasSize(5);
  }

  @Test
  public void callersWithoutIdentityBypassTheCaches() throws Exception {
    TestCatalog catalog =
        initializedCatalog(
            ImmutableMap.of(
                "parentProject",
                "billing-project",
                "gcpAccessTokenProvider",
                "com.example.CustomAccessTokenProvider"));

    Table table1 = catalog.loadTable(IDENTIFIER);
    Table table2 = catalog.loadTable(IDENTIFIER);
    assertThat(catalog.namespaceExists(NAMESPACE)).isTrue();
    assertThat(catalog.namespaceExists(NAMESPACE)).isTrue();

    assertThat(table2).isNotSameInstanceAs(table1);
    // initialize(), two loadTable() and two namespaceExists() calls each created their own client.
    assertThat(catalog.clients).hasSize(5);
    verify(catalog.clients.get(3)).datasetExists(any());
    verify(catalog.clients.get(4)).datasetExists(any());
  }

  @Test
  public void namespaceChangesInvalidateDatasetExistence() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);
    catalog.datasetExists = false;
    String[] namespace = {"new_dataset"};

    assertThat(catalog.namespaceExists(namespace)).isFalse();
    assertThat(runAs(alice, () -> catalog.namespaceExists(namespace))).isFalse();
    catalog.createNamespace(namespace, ImmutableMap.of());
    assertThat(catalog.namespaceExists(namespace)).isTrue();
    assertThat(runAs(alice, () -> catalog.namespaceExists(namespace))).isTrue();
    assertThat(runAs(alice, () -> catalog.dropNamespace(namespace, /* cascade */ true))).isTrue();
    assertThat(catalog.namespaceExists(namespace)).isFalse();
    assertThat(runAs(alice, () -> catalog.namespaceExists(namespace))).isFalse();
  }

  @Test
  public void failedInitializeLeavesCatalogUninitialized() {
    TestCatalog catalog = new TestCatalog();
    catalog.clientCreationFailure = new RuntimeException("boom");

    assertThrows(
        BigQueryConnectorException.class,
        () -> catalog.initialize("bigquery", new CaseInsensitiveStringMap(OPTIONS)));
    assertThrows(IllegalStateException.class, catalog::listNamespaces);
  }

  @Test
  public void cascadeDropNamespaceEvictsCachedTables() throws Exception {
    TestCatalog catalog = initializedCatalog(OPTIONS);
    Table first = catalog.loadTable(IDENTIFIER);
    assertThat(catalog.loadTable(IDENTIFIER)).isSameInstanceAs(first);

    assertThat(catalog.dropNamespace(NAMESPACE, /* cascade */ true)).isTrue();
    catalog.createNamespace(NAMESPACE, ImmutableMap.of());
    Table afterRecreate = catalog.loadTable(IDENTIFIER);

    assertThat(afterRecreate).isNotSameInstanceAs(first);
  }

  @Test
  public void catalogExplicitCredentialsOnlyIgnoresSessionCredentialsAndImpersonation()
      throws Exception {
    spark.conf().set(CONF_PREFIX + "gcpAccessToken", "session-token");
    spark
        .conf()
        .set(
            CONF_PREFIX + "gcpImpersonationServiceAccount",
            "session-sa@example.iam.gserviceaccount.com");
    spark
        .conf()
        .set(
            CONF_PREFIX + "gcpImpersonationServiceAccountForUser.Alice",
            "alice-sa@example.iam.gserviceaccount.com");
    spark
        .conf()
        .set(
            CONF_PREFIX + "credentialsScopes", "https://www.googleapis.com/auth/bigquery.readonly");
    try {
      // Catalog credentialsFile alone supersedes higher-precedence session gcpAccessToken.
      TestCatalog fileCatalog =
          initializedCatalog(
              ImmutableMap.of(
                  "parentProject", "billing-project", "credentialsFile", "/catalog/sa.json"));
      SparkBigQueryConfig fileConfig = fileCatalog.clientConfigs.get(0);
      assertThat(fileConfig.getCredentialsFile()).hasValue("/catalog/sa.json");
      assertThat(fileConfig.getAccessToken()).isEmpty();

      // With useExplicitCredentialsOnly=true, session impersonation and scopes are also ignored,
      // and mutating session credentials/impersonation does not change the catalog's caller scope.
      TestCatalog isolatedCatalog =
          initializedCatalog(
              ImmutableMap.of(
                  "parentProject",
                  "billing-project",
                  "gcpAccessToken",
                  "catalog-token",
                  "useExplicitCredentialsOnly",
                  "true"));
      SparkBigQueryConfig isolatedConfig = isolatedCatalog.clientConfigs.get(0);
      assertThat(isolatedConfig.getAccessToken()).hasValue("catalog-token");
      assertThat(isolatedConfig.getImpersonationServiceAccount()).isEmpty();
      assertThat(isolatedConfig.getImpersonationServiceAccountsForUsers())
          .hasValue(ImmutableMap.of());
      assertThat(isolatedConfig.getCredentialsScopes()).isEmpty();

      Table firstTable = isolatedCatalog.loadTable(IDENTIFIER);
      spark.conf().set(CONF_PREFIX + "gcpAccessToken", "other-session-token");
      spark
          .conf()
          .set(
              CONF_PREFIX + "gcpImpersonationServiceAccount",
              "other-session-sa@example.iam.gserviceaccount.com");
      assertThat(isolatedCatalog.loadTable(IDENTIFIER)).isSameInstanceAs(firstTable);
      assertThat(isolatedCatalog.clients).hasSize(1);
    } finally {
      spark.conf().unset(CONF_PREFIX + "gcpAccessToken");
      spark.conf().unset(CONF_PREFIX + "gcpImpersonationServiceAccount");
      spark.conf().unset(CONF_PREFIX + "gcpImpersonationServiceAccountForUser.Alice");
      spark.conf().unset(CONF_PREFIX + "credentialsScopes");
    }
  }

  private static TestCatalog initializedCatalog(Map<String, String> options) {
    TestCatalog catalog = new TestCatalog();
    catalog.initialize("bigquery", new CaseInsensitiveStringMap(options));
    return catalog;
  }

  private static String currentUser() throws Exception {
    return UserGroupInformation.getCurrentUser().getShortUserName();
  }

  private static <T> T runAs(UserGroupInformation user, PrivilegedExceptionAction<T> action)
      throws Exception {
    return user.doAs(action);
  }

  /** Records the clients and tables that the catalog creates, instead of contacting BigQuery. */
  private static class TestCatalog extends BigQueryCatalog {
    final List<BigQueryClient> clients = new CopyOnWriteArrayList<>();
    final List<SparkBigQueryConfig> clientConfigs = new CopyOnWriteArrayList<>();
    final List<String> clientUsers = new CopyOnWriteArrayList<>();
    final List<SparkSession> clientSessions = new CopyOnWriteArrayList<>();
    final List<Table> tables = new CopyOnWriteArrayList<>();
    final List<Map<String, String>> tableOptions = new CopyOnWriteArrayList<>();
    volatile boolean datasetExists = true;
    volatile RuntimeException clientCreationFailure;
    volatile RuntimeException tableCreationFailure;

    @Override
    BigQueryClient createBigQueryClient(SparkSession session, SparkBigQueryConfig config) {
      if (clientCreationFailure != null) {
        throw clientCreationFailure;
      }
      BigQueryClient client = mock(BigQueryClient.class);
      when(client.tableExists(any())).thenReturn(true);
      when(client.deleteTable(any())).thenReturn(true);
      when(client.listTables(any(), any())).thenReturn(ImmutableList.of());
      when(client.listDatasets()).thenReturn(ImmutableList.of());
      when(client.datasetExists(any())).thenAnswer(invocation -> datasetExists);
      doAnswer(
              invocation -> {
                datasetExists = true;
                return null;
              })
          .when(client)
          .createDataset(any(), any());
      when(client.deleteDataset(any(), anyBoolean()))
          .thenAnswer(
              invocation -> {
                datasetExists = false;
                return true;
              });
      DatasetInfo dataset = mock(DatasetInfo.class);
      when(dataset.getLocation()).thenReturn("US");
      when(dataset.getCreationTime()).thenReturn(0L);
      when(client.getDataset(any())).thenReturn(dataset);
      when(client.createTable(any(), any(), any()))
          .thenAnswer(
              invocation -> {
                if (tableCreationFailure != null) {
                  throw tableCreationFailure;
                }
                return null;
              });
      clients.add(client);
      clientConfigs.add(config);
      clientUsers.add(config.getLoggedInUserName());
      clientSessions.add(session);
      return client;
    }

    @Override
    Table createBigQueryTable(Map<String, String> options) {
      Table table = mock(Table.class);
      tables.add(table);
      tableOptions.add(options);
      return table;
    }
  }
}
