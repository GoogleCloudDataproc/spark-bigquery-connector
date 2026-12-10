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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.connector.common.BigQueryClient;
import com.google.cloud.bigquery.connector.common.BigQueryConnectorException;
import com.google.inject.Injector;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.Logger;

public class BigQueryCatalogTest {

  private static final String INIT_LOG_MESSAGE =
      "Initializing BigQuery table catalog [{}] with options: {}";

  private static Injector createMockInjector() {
    Injector injector = mock(Injector.class);
    BigQueryClient bigQueryClient = mock(BigQueryClient.class);
    SparkBigQueryConfig config = mock(SparkBigQueryConfig.class);
    when(config.getAllowMapTypeConversion()).thenReturn(true);
    when(config.getBigNumericDefaultPrecision()).thenReturn(76);
    when(config.getBigNumericDefaultScale()).thenReturn(38);
    when(injector.getInstance(BigQueryClient.class)).thenReturn(bigQueryClient);
    when(injector.getInstance(SparkBigQueryConfig.class)).thenReturn(config);
    return injector;
  }

  @Test
  public void testInitializeRedactsSensitiveOptionsAndPreservesRealOptions() {
    Logger mockLogger = mock(Logger.class);
    when(mockLogger.isInfoEnabled()).thenReturn(true);
    Injector mockInjector = createMockInjector();
    AtomicReference<Map<String, String>> capturedInjectorOptions = new AtomicReference<>();

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          Injector createInjector(Map<String, String> catalogOptions) {
            capturedInjectorOptions.set(catalogOptions);
            return mockInjector;
          }
        };

    Map<String, String> rawOptions = new LinkedHashMap<>();
    rawOptions.put("projectId", "my-project");
    rawOptions.put("bigquery_location", "US");
    rawOptions.put("credentials", "super-secret-sa-key");
    rawOptions.put("gcpAccessToken", "dummy-super-secret-token");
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
            "proxyPassword",
            SparkBigQueryUtil.REDACTED_VALUE,
            "gcpAccessTokenProviderConfig",
            SparkBigQueryUtil.REDACTED_VALUE);
    String loggedString = loggedOptions.toString();
    assertThat(loggedString).doesNotContain("super-secret-sa-key");
    assertThat(loggedString).doesNotContain("dummy-super-secret-token");
    assertThat(loggedString).doesNotContain("super-secret-proxy-password");
    assertThat(loggedString).doesNotContain("super-secret-provider-config");

    // Unredacted options must still be passed to InjectorBuilder and retained for loadTable.
    assertThat(capturedInjectorOptions.get()).isEqualTo(rawOptions);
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
    Injector mockInjector = createMockInjector();

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          Injector createInjector(Map<String, String> catalogOptions) {
            return mockInjector;
          }
        };

    Map<String, String> rawOptions = new LinkedHashMap<>();
    rawOptions.put("CREDENTIALS", "secret-upper-cred");
    rawOptions.put("GcpAccessToken", "secret-mixed-token");
    rawOptions.put("PROXYPASSWORD", "secret-upper-pass");
    rawOptions.put("gcpaccesstokenproviderconfig", "secret-lower-config");
    rawOptions.put("spark.datasource.bigquery.credentials", "secret-prefixed-cred");
    rawOptions.put("fs.gs.proxy.password", "secret-gcs-pass");
    rawOptions.put("proxyAddress", "http://user:secret-uri-pass@proxy.example.com:8080");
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
            "PROXYPASSWORD",
            SparkBigQueryUtil.REDACTED_VALUE,
            "gcpaccesstokenproviderconfig",
            SparkBigQueryUtil.REDACTED_VALUE,
            "spark.datasource.bigquery.credentials",
            SparkBigQueryUtil.REDACTED_VALUE,
            "fs.gs.proxy.password",
            SparkBigQueryUtil.REDACTED_VALUE,
            "proxyAddress",
            SparkBigQueryUtil.REDACTED_VALUE,
            "credentialsFile",
            "/etc/keys/sa.json");
    assertThat(loggedOptions.toString()).doesNotContain("secret-");
  }

  @Test
  public void testInitializeSkipsRedactionLogWhenInfoDisabled() {
    Logger mockLogger = mock(Logger.class);
    when(mockLogger.isInfoEnabled()).thenReturn(false);
    Injector mockInjector = createMockInjector();

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          Injector createInjector(Map<String, String> catalogOptions) {
            return mockInjector;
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
    RuntimeException failure = new IllegalStateException("injector failure");

    BigQueryCatalog catalog =
        new BigQueryCatalog(mockLogger) {
          @Override
          Injector createInjector(Map<String, String> catalogOptions) {
            throw failure;
          }
        };

    Map<String, String> rawOptions = new LinkedHashMap<>();
    rawOptions.put("projectId", "my-project");
    rawOptions.put("credentials", "secret-sa-key");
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
}
