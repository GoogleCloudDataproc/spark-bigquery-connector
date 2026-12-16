/*
 * Copyright 2022 Google LLC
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

import static com.google.common.truth.Truth.*;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.google.api.core.ApiFunction;
import com.google.api.gax.core.BackgroundResource;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.api.gax.rpc.HeaderProvider;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.bigquery.QueryJobConfiguration.Priority;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.common.base.Objects;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ProxiedSocketAddress;
import io.grpc.ProxyDetector;
import io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.PrivateKey;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.Test;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;

public class BigQueryClientFactoryTest {
  private static final String CLIENT_EMAIL =
      "36680232662-vrd7ji19qe3nelgchd0ah2csanun6bnr@developer.gserviceaccount.com";
  private static final String PRIVATE_KEY_ID = "d84a4fefcf50791d4a90f2d7af17469d6282df9d";
  private static final Collection<String> SCOPES = Collections.singletonList("dummy.scope");
  private static final String USER = "user@example.com";
  private static final String PROJECT_ID = "project-id";

  private final PrivateKey privateKey = mock(PrivateKey.class);
  private final BigQueryCredentialsSupplier bigQueryCredentialsSupplier =
      mock(BigQueryCredentialsSupplier.class);
  private final BigQueryConfig bigQueryConfig = mock(BigQueryConfig.class);
  // initialized in the constructor due dependency on bigQueryConfig
  private final HeaderProvider headerProvider;
  private final BigQueryProxyConfig bigQueryProxyConfig =
      new BigQueryProxyConfig() {
        @Override
        public Optional<URI> getProxyUri() {
          return Optional.empty();
        }

        @Override
        public Optional<String> getProxyUsername() {
          return Optional.empty();
        }

        @Override
        public Optional<String> getProxyPassword() {
          return Optional.empty();
        }
      };

  public BigQueryClientFactoryTest() {
    when(bigQueryConfig.useParentProjectForMetadataOperations()).thenReturn(false);
    this.headerProvider = HttpUtil.createHeaderProvider(bigQueryConfig, "test-agent");
  }

  @After
  public void shutDownClients() {
    // The clients are cached JVM-wide, so that each test starts with empty caches
    BigQueryClientFactory.shutdownAllClients();
  }

  @Test
  public void testGetReadClientForSameClientFactory() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient = clientFactory.getBigQueryReadClient();
    assertNotNull(readClient);

    BigQueryReadClient readClient2 = clientFactory.getBigQueryReadClient();
    assertNotNull(readClient2);

    assertSame(readClient, readClient2);
  }

  @Test
  public void testReadRowsChannelSelectorHasOneEntryPerPooledChannel() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(4);

    ReadRowsChannelSelector selector = clientFactory.getReadRowsChannelSelector();
    assertThat(selector.getNumChannels()).isEqualTo(4);
    assertThat(clientFactory.getReadRowsChannelSelector()).isSameInstanceAs(selector);
  }

  @Test
  public void testReadRowsChannelSelectorIsSharedWithTheCachedReadClient() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("localhost:9999"), /* channelPoolSize= */ 2));
    BigQueryReadClient readClient = clientFactory.getBigQueryReadClient();

    // The channel pool size is not part of the client cache key, so a second factory reuses the
    // cached client, and must use the selector that matches that client's pool.
    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("localhost:9999"), /* channelPoolSize= */ 5));

    assertThat(clientFactory2.getBigQueryReadClient()).isSameInstanceAs(readClient);
    ReadRowsChannelSelector selector = clientFactory2.getReadRowsChannelSelector();
    assertThat(selector.getNumChannels()).isEqualTo(2);
    assertThat(clientFactory.getReadRowsChannelSelector()).isSameInstanceAs(selector);
    ReadRowsThroughputStats stats = clientFactory2.getReadRowsThroughputStats();
    assertThat(stats).isNotNull();
    assertThat(clientFactory.getReadRowsThroughputStats()).isSameInstanceAs(stats);
  }

  @Test
  public void testGetReadClientWithUserAgent() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient = clientFactory.getBigQueryReadClient();
    assertNotNull(readClient);

    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient2 = clientFactory2.getBigQueryReadClient();
    assertNotNull(readClient2);

    assertSame(readClient, readClient2);

    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            HttpUtil.createHeaderProvider(bigQueryConfig, "test-agent-2"),
            bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient3 = clientFactory3.getBigQueryReadClient();
    assertNotNull(readClient3);

    assertNotSame(readClient, readClient3);
    assertNotSame(readClient2, readClient3);
  }

  @Test
  public void testGetReadClientWithBigQueryConfig() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("US:8080")));

    BigQueryReadClient readClient = clientFactory.getBigQueryReadClient();
    assertNotNull(readClient);

    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("US:8080")));

    BigQueryReadClient readClient2 = clientFactory2.getBigQueryReadClient();
    assertNotNull(readClient2);

    assertSame(readClient, readClient2);

    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("EU:8080")));

    BigQueryReadClient readClient3 = clientFactory3.getBigQueryReadClient();
    assertNotNull(readClient3);

    assertNotSame(readClient, readClient3);
    assertNotSame(readClient2, readClient3);
  }

  @Test
  public void testGetReadClientWithServiceAccountCredentials() {
    when(bigQueryCredentialsSupplier.getCredentials())
        .thenReturn(createServiceAccountCredentials("test-client-id"));
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient = clientFactory.getBigQueryReadClient();
    assertNotNull(readClient);

    when(bigQueryCredentialsSupplier.getCredentials())
        .thenReturn(createServiceAccountCredentials("test-client-id"));
    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient2 = clientFactory2.getBigQueryReadClient();
    assertNotNull(readClient2);

    assertSame(readClient, readClient2);

    when(bigQueryCredentialsSupplier.getCredentials())
        .thenReturn(createServiceAccountCredentials("test-client-id-2"));
    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient3 = clientFactory3.getBigQueryReadClient();
    assertNotNull(readClient3);

    assertNotSame(readClient, readClient3);
    assertNotSame(readClient2, readClient3);
  }

  @Test
  public void testGetWriteClientForSameClientFactory() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);

    BigQueryWriteClient writeClient = clientFactory.getBigQueryWriteClient();
    assertNotNull(writeClient);

    BigQueryWriteClient writeClient2 = clientFactory.getBigQueryWriteClient();
    assertNotNull(writeClient2);

    assertSame(writeClient, writeClient2);
  }

  @Test
  public void testGetWriteClientWithUserAgent() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);

    BigQueryWriteClient writeClient = clientFactory.getBigQueryWriteClient();
    assertNotNull(writeClient);

    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);

    BigQueryWriteClient writeClient2 = clientFactory2.getBigQueryWriteClient();
    assertNotNull(writeClient2);

    assertSame(writeClient, writeClient2);

    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            HttpUtil.createHeaderProvider(bigQueryConfig, "test-agent-2"),
            bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);

    BigQueryWriteClient writeClient3 = clientFactory3.getBigQueryWriteClient();
    assertNotNull(writeClient3);

    assertNotSame(writeClient, writeClient3);
    assertNotSame(writeClient2, writeClient3);
  }

  @Test
  public void testGetWriteClientWithBigQueryConfig() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("US:8080")));

    BigQueryWriteClient writeClient = clientFactory.getBigQueryWriteClient();
    assertNotNull(writeClient);

    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("US:8080")));

    BigQueryWriteClient writeClient2 = clientFactory2.getBigQueryWriteClient();
    assertNotNull(writeClient2);

    assertSame(writeClient, writeClient2);

    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("EU:8080")));

    BigQueryWriteClient writeClient3 = clientFactory3.getBigQueryWriteClient();
    assertNotNull(writeClient3);

    assertNotSame(writeClient, writeClient3);
    assertNotSame(writeClient2, writeClient3);
  }

  @Test
  public void testGetWriteClientWithServiceAccountCredentials() throws Exception {
    when(bigQueryCredentialsSupplier.getCredentials())
        .thenReturn(createServiceAccountCredentials("test-client-id"));
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);

    BigQueryWriteClient writeClient = clientFactory.getBigQueryWriteClient();
    assertNotNull(writeClient);

    when(bigQueryCredentialsSupplier.getCredentials())
        .thenReturn(createServiceAccountCredentials("test-client-id"));
    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);

    BigQueryWriteClient writeClient2 = clientFactory2.getBigQueryWriteClient();
    assertNotNull(writeClient2);

    assertSame(writeClient, writeClient2);

    when(bigQueryCredentialsSupplier.getCredentials())
        .thenReturn(createServiceAccountCredentials("test-client-id-2"));
    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getClientCreationHashCode()).thenReturn(1234);
    when(bigQueryConfig.areClientCreationConfigsEqual(bigQueryConfig)).thenReturn(true);

    BigQueryWriteClient writeClient3 = clientFactory3.getBigQueryWriteClient();
    assertNotNull(writeClient3);

    assertNotSame(writeClient, writeClient3);
    assertNotSame(writeClient2, writeClient3);
  }

  @Test
  public void testGetReadClientWithSameAndDifferentBQConfig() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("EU:8080")));

    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("EU:8080")));

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(bigQueryConfig.getChannelPoolSize()).thenReturn(1);

    BigQueryReadClient readClient = clientFactory.getBigQueryReadClient();
    assertNotNull(readClient);

    BigQueryReadClient readClient2 = clientFactory2.getBigQueryReadClient();
    assertNotNull(readClient2);

    BigQueryReadClient readClient3 = clientFactory3.getBigQueryReadClient();
    assertNotNull(readClient3);

    assertNotSame(readClient, readClient2);
    assertNotSame(readClient, readClient3);
    assertSame(readClient2, readClient3);
  }

  @Test
  public void testGetWriteClientWithSameAndDifferentBQConfig() {
    BigQueryClientFactory clientFactory =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, bigQueryConfig);

    BigQueryClientFactory clientFactory2 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("EU:8080")));

    BigQueryClientFactory clientFactory3 =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("EU:8080")));

    when(bigQueryConfig.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);

    BigQueryWriteClient writeClient = clientFactory.getBigQueryWriteClient();
    assertNotNull(writeClient);

    BigQueryWriteClient writeClient2 = clientFactory2.getBigQueryWriteClient();
    assertNotNull(writeClient2);

    BigQueryWriteClient writeClient3 = clientFactory3.getBigQueryWriteClient();
    assertNotNull(writeClient3);

    assertNotSame(writeClient, writeClient2);
    assertNotSame(writeClient, writeClient3);
    assertSame(writeClient2, writeClient3);
  }

  @Test
  public void testHashCodeWithExternalAccountCredentials() throws Exception {
    // Credentials taken from https://google.aip.dev/auth/4117:
    Credentials credentials =
        GoogleCredentials.fromStream(
            getClass().getResourceAsStream("/external-account-credentials.json"));

    when(bigQueryCredentialsSupplier.getCredentials()).thenReturn(credentials);

    BigQueryClientFactory factory =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            FixedHeaderProvider.create("foo", "bar"),
            new TestBigQueryConfig(Optional.empty()));

    int hashCode1 = factory.hashCode();
    int hashCode2 = factory.hashCode();
    assertThat(hashCode2).isEqualTo(hashCode1);
  }

  @Test
  public void testGetCredentials_ImpersonatedCredentials_calendarNotNullAfterDeserialization()
      throws Exception {

    // 1. Mock dependencies and make them serializable
    HeaderProvider headerProvider = mock(HeaderProvider.class, withSettings().serializable());
    BigQueryConfig bqConfig =
        mock(
            BigQueryConfig.class,
            withSettings().serializable().defaultAnswer(Answers.RETURNS_DEEP_STUBS));
    BigQueryCredentialsSupplier credentialsSupplier =
        mock(BigQueryCredentialsSupplier.class, withSettings().serializable());

    // 2. Create source credentials for ImpersonatedCredentials (can be a simple serializable mock)
    GoogleCredentials sourceCredentials =
        mock(GoogleCredentials.class, withSettings().serializable());
    when(sourceCredentials.createScopedRequired()).thenReturn(false);

    // 3. Create original ImpersonatedCredentials
    ImpersonatedCredentials originalCredentials =
        ImpersonatedCredentials.newBuilder()
            .setSourceCredentials(sourceCredentials)
            .setTargetPrincipal("dummy-target@example.com") // Dummy principal is fine
            .setScopes(Collections.singletonList("https://www.googleapis.com/auth/cloud-platform"))
            .build();

    when(credentialsSupplier.getCredentials()).thenReturn(originalCredentials);

    // 4. Create and serialize BigQueryClientFactory
    BigQueryClientFactory factory =
        new BigQueryClientFactory(credentialsSupplier, headerProvider, bqConfig);

    byte[] serializedFactory;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(factory);
      serializedFactory = baos.toByteArray();
    }

    // 5. Deserialize BigQueryClientFactory
    BigQueryClientFactory deserializedFactory;
    try (ByteArrayInputStream bais = new ByteArrayInputStream(serializedFactory);
        ObjectInputStream ois = new ObjectInputStream(bais)) {
      deserializedFactory = (BigQueryClientFactory) ois.readObject();
    }

    // 6. Get credentials from deserialized factory
    Credentials credentialsFromFactory = deserializedFactory.getCredentials();

    // 7. Assertions using Google Truth
    assertThat(credentialsFromFactory).isInstanceOf(ImpersonatedCredentials.class);

    ImpersonatedCredentials deserializedImpersonatedCredentials =
        (ImpersonatedCredentials) credentialsFromFactory;

    // The core assertion: verify the calendar is not null after deserialization
    // and the factory's getCredentials() logic has run.
    // Accessing the calendar field via reflection as it's not public
    java.lang.reflect.Field calendarField =
        ImpersonatedCredentials.class.getDeclaredField("calendar");
    calendarField.setAccessible(true);
    Calendar calendar = (Calendar) calendarField.get(deserializedImpersonatedCredentials);
    assertThat(calendar).isNotNull();
  }

  @Test
  public void testReadClientPreservesProxyWithAuthWhenFlowControlWindowIsSet() throws Exception {
    URI proxyUri = URI.create("http://127.0.0.1:8080");
    int flowControlWindowBytes = 4 * 1024 * 1024;
    TestBigQueryConfig config =
        new TestBigQueryConfig(
            Optional.of("proxy-auth-and-flow:443"),
            1,
            new TestProxyConfig(
                Optional.of(proxyUri), Optional.of("proxy-user"), Optional.of("proxy-pass")),
            Optional.of(flowControlWindowBytes));

    BigQueryReadClient readClient =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, config)
            .getBigQueryReadClient();
    ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> configurator =
        extractChannelConfigurator(readClient);
    assertThat(configurator).isNotNull();

    NettyChannelBuilder nettyBuilder = NettyChannelBuilder.forTarget("localhost:443");
    ManagedChannelBuilder<?> configuredBuilder = configurator.apply(nettyBuilder);
    assertThat(configuredBuilder).isSameInstanceAs(nettyBuilder);

    assertThat(getNettyFlowControlWindow(nettyBuilder)).isEqualTo(flowControlWindowBytes);
    assertThat(isNettyAutoFlowControl(nettyBuilder)).isFalse();
    assertProxyDetector(
        getNettyProxyDetector(nettyBuilder), "127.0.0.1", 8080, "proxy-user", "proxy-pass");

    // Non-Netty ManagedChannelBuilder should still receive the proxy detector without failing.
    ManagedChannelBuilder<?> nonNettyBuilder = mock(ManagedChannelBuilder.class);
    when(nonNettyBuilder.proxyDetector(any(ProxyDetector.class)))
        .thenAnswer(invocation -> nonNettyBuilder);
    ManagedChannelBuilder<?> configuredNonNetty = configurator.apply(nonNettyBuilder);
    assertThat(configuredNonNetty).isSameInstanceAs(nonNettyBuilder);

    ArgumentCaptor<ProxyDetector> captor = ArgumentCaptor.forClass(ProxyDetector.class);
    verify(nonNettyBuilder).proxyDetector(captor.capture());
    assertProxyDetector(captor.getValue(), "127.0.0.1", 8080, "proxy-user", "proxy-pass");
  }

  @Test
  public void testReadClientPreservesProxyWithoutAuthWhenFlowControlWindowIsSet() throws Exception {
    URI proxyUri = URI.create("http://127.0.0.1:8081");
    int flowControlWindowBytes = 2 * 1024 * 1024;
    TestBigQueryConfig config =
        new TestBigQueryConfig(
            Optional.of("proxy-noauth-and-flow:443"),
            1,
            new TestProxyConfig(Optional.of(proxyUri), Optional.empty(), Optional.empty()),
            Optional.of(flowControlWindowBytes));

    BigQueryReadClient readClient =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, config)
            .getBigQueryReadClient();
    ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> configurator =
        extractChannelConfigurator(readClient);
    assertThat(configurator).isNotNull();

    NettyChannelBuilder nettyBuilder = NettyChannelBuilder.forTarget("localhost:443");
    configurator.apply(nettyBuilder);

    assertThat(getNettyFlowControlWindow(nettyBuilder)).isEqualTo(flowControlWindowBytes);
    assertThat(isNettyAutoFlowControl(nettyBuilder)).isFalse();
    assertProxyDetector(getNettyProxyDetector(nettyBuilder), "127.0.0.1", 8081, null, null);
  }

  @Test
  public void testReadClientWithProxyOnly() throws Exception {
    URI proxyUri = URI.create("http://127.0.0.1:8082");
    TestBigQueryConfig config =
        new TestBigQueryConfig(
            Optional.of("proxy-only:443"),
            1,
            new TestProxyConfig(Optional.of(proxyUri), Optional.empty(), Optional.empty()),
            Optional.empty());

    BigQueryReadClient readClient =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, config)
            .getBigQueryReadClient();
    ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> configurator =
        extractChannelConfigurator(readClient);
    assertThat(configurator).isNotNull();

    NettyChannelBuilder nettyBuilder = NettyChannelBuilder.forTarget("localhost:443");
    configurator.apply(nettyBuilder);

    assertThat(getNettyFlowControlWindow(nettyBuilder))
        .isEqualTo(NettyChannelBuilder.DEFAULT_FLOW_CONTROL_WINDOW);
    assertThat(isNettyAutoFlowControl(nettyBuilder)).isTrue();
    assertProxyDetector(getNettyProxyDetector(nettyBuilder), "127.0.0.1", 8082, null, null);
  }

  @Test
  public void testReadClientWithFlowControlWindowOnly() throws Exception {
    int flowControlWindowBytes = 8 * 1024 * 1024;
    TestBigQueryConfig config =
        new TestBigQueryConfig(
            Optional.of("flow-only:443"),
            1,
            bigQueryProxyConfig,
            Optional.of(flowControlWindowBytes));

    BigQueryReadClient readClient =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, config)
            .getBigQueryReadClient();
    ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> configurator =
        extractChannelConfigurator(readClient);
    assertThat(configurator).isNotNull();

    NettyChannelBuilder nettyBuilder = NettyChannelBuilder.forTarget("localhost:443");
    configurator.apply(nettyBuilder);

    assertThat(getNettyFlowControlWindow(nettyBuilder)).isEqualTo(flowControlWindowBytes);
    assertThat(isNettyAutoFlowControl(nettyBuilder)).isFalse();
    assertThat(getNettyProxyDetector(nettyBuilder)).isNull();
  }

  @Test
  public void testReadClientWithNeitherProxyNorFlowControlWindow() {
    TestBigQueryConfig config =
        new TestBigQueryConfig(
            Optional.of("neither-proxy-nor-flow:443"), 1, bigQueryProxyConfig, Optional.empty());

    BigQueryReadClient readClient =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, config)
            .getBigQueryReadClient();
    assertThat(extractChannelConfigurator(readClient)).isNull();
  }

  @Test
  public void testWriteClientConfiguresProxy() throws Exception {
    URI proxyUri = URI.create("http://127.0.0.1:8083");
    TestBigQueryConfig config =
        new TestBigQueryConfig(
            Optional.of("write-proxy:443"),
            1,
            new TestProxyConfig(
                Optional.of(proxyUri), Optional.of("write-user"), Optional.of("write-pass")),
            Optional.of(4 * 1024 * 1024));

    BigQueryWriteClient writeClient =
        new BigQueryClientFactory(bigQueryCredentialsSupplier, headerProvider, config)
            .getBigQueryWriteClient();
    InstantiatingGrpcChannelProvider provider =
        (InstantiatingGrpcChannelProvider) writeClient.getSettings().getTransportChannelProvider();
    ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> configurator =
        provider.toBuilder().getChannelConfigurator();
    assertThat(configurator).isNotNull();

    NettyChannelBuilder nettyBuilder = NettyChannelBuilder.forTarget("localhost:443");
    configurator.apply(nettyBuilder);
    assertProxyDetector(
        getNettyProxyDetector(nettyBuilder), "127.0.0.1", 8083, "write-user", "write-pass");
  }

  @Test
  public void testComposeChannelConfigurator() {
    InstantiatingGrpcChannelProvider.Builder builder =
        InstantiatingGrpcChannelProvider.newBuilder();
    List<String> calls = new ArrayList<>();
    ManagedChannelBuilder<?> input = mock(ManagedChannelBuilder.class);
    ManagedChannelBuilder<?> afterFirst = mock(ManagedChannelBuilder.class);
    ManagedChannelBuilder<?> afterSecond = mock(ManagedChannelBuilder.class);

    // Null configurator is a no-op when none is set.
    BigQueryClientFactory.composeChannelConfigurator(builder, null);
    assertThat(builder.getChannelConfigurator()).isNull();

    // First configurator is set directly.
    BigQueryClientFactory.composeChannelConfigurator(
        builder,
        cb -> {
          assertThat(cb).isSameInstanceAs(input);
          calls.add("first");
          return afterFirst;
        });
    assertThat(builder.getChannelConfigurator()).isNotNull();

    // Null configurator preserves the existing configurator.
    BigQueryClientFactory.composeChannelConfigurator(builder, null);

    // Second configurator runs after the first and receives the first configurator's return value.
    BigQueryClientFactory.composeChannelConfigurator(
        builder,
        cb -> {
          assertThat(cb).isSameInstanceAs(afterFirst);
          calls.add("second");
          return afterSecond;
        });

    ManagedChannelBuilder<?> result = builder.getChannelConfigurator().apply(input);
    assertThat(result).isSameInstanceAs(afterSecond);
    assertThat(calls).containsExactly("first", "second").inOrder();
  }

  private static ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder>
      extractChannelConfigurator(BigQueryReadClient readClient) {
    InstantiatingGrpcChannelProvider provider =
        (InstantiatingGrpcChannelProvider) readClient.getSettings().getTransportChannelProvider();
    return provider.toBuilder().getChannelConfigurator();
  }

  private static int getNettyFlowControlWindow(NettyChannelBuilder builder) throws Exception {
    Field field = NettyChannelBuilder.class.getDeclaredField("flowControlWindow");
    field.setAccessible(true);
    return field.getInt(builder);
  }

  private static boolean isNettyAutoFlowControl(NettyChannelBuilder builder) throws Exception {
    Field field = NettyChannelBuilder.class.getDeclaredField("autoFlowControl");
    field.setAccessible(true);
    return field.getBoolean(builder);
  }

  private static ProxyDetector getNettyProxyDetector(NettyChannelBuilder builder) throws Exception {
    Field delegateField = NettyChannelBuilder.class.getDeclaredField("managedChannelImplBuilder");
    delegateField.setAccessible(true);
    Object managedChannelImplBuilder = delegateField.get(builder);
    Field proxyDetectorField =
        managedChannelImplBuilder.getClass().getDeclaredField("proxyDetector");
    proxyDetectorField.setAccessible(true);
    return (ProxyDetector) proxyDetectorField.get(managedChannelImplBuilder);
  }

  private static void assertProxyDetector(
      ProxyDetector proxyDetector,
      String expectedHost,
      int expectedPort,
      String expectedUsername,
      String expectedPassword)
      throws Exception {
    assertThat(proxyDetector).isNotNull();
    InetSocketAddress target =
        InetSocketAddress.createUnresolved("bigquerystorage.googleapis.com", 443);
    ProxiedSocketAddress proxiedAddress = proxyDetector.proxyFor(target);
    assertThat(proxiedAddress).isInstanceOf(HttpConnectProxiedSocketAddress.class);
    HttpConnectProxiedSocketAddress connectAddress =
        (HttpConnectProxiedSocketAddress) proxiedAddress;
    assertThat(connectAddress.getProxyAddress())
        .isEqualTo(new InetSocketAddress(expectedHost, expectedPort));
    assertThat(connectAddress.getTargetAddress()).isEqualTo(target);
    assertThat(connectAddress.getUsername()).isEqualTo(expectedUsername);
    assertThat(connectAddress.getPassword()).isEqualTo(expectedPassword);
  }

  @Test
  public void testClientsAreNotSharedAcrossDistinctAccessTokens() {
    // GoogleCredentials.equals() ignores the access token
    BigQueryClientFactory factoryA =
        factoryWithCredentials(GoogleCredentials.create(new AccessToken("token-a", null)));
    BigQueryClientFactory factoryB =
        factoryWithCredentials(GoogleCredentials.create(new AccessToken("token-b", null)));
    BigQueryClientFactory otherFactoryA =
        factoryWithCredentials(GoogleCredentials.create(new AccessToken("token-a", null)));

    assertThat(factoryB.getBigQueryReadClient())
        .isNotSameInstanceAs(factoryA.getBigQueryReadClient());
    assertThat(factoryB.getBigQueryWriteClient())
        .isNotSameInstanceAs(factoryA.getBigQueryWriteClient());
    assertThat(otherFactoryA.getBigQueryReadClient())
        .isSameInstanceAs(factoryA.getBigQueryReadClient());
    assertThat(otherFactoryA.getBigQueryWriteClient())
        .isSameInstanceAs(factoryA.getBigQueryWriteClient());
    // Factories are equal if and only if they share clients
    assertThat(factoryB).isNotEqualTo(factoryA);
    assertThat(otherFactoryA).isEqualTo(factoryA);
    assertThat(otherFactoryA.hashCode()).isEqualTo(factoryA.hashCode());
  }

  @Test
  public void testClientsAreNotSharedAcrossUsersOfACustomAccessTokenProvider() {
    // A custom provider may resolve its principal from the current user
    Credentials credentials =
        new AccessTokenProviderCredentials(
            new ClientCacheKeyTest.TestAccessTokenProvider("current-user"));
    BigQueryClientFactory alice =
        new BigQueryClientFactory(
            supplierOf(credentials), headerProvider, customAccessTokenProviderConfig("alice"));
    BigQueryClientFactory bob =
        new BigQueryClientFactory(
            supplierOf(credentials), headerProvider, customAccessTokenProviderConfig("bob"));
    BigQueryClientFactory otherAlice =
        new BigQueryClientFactory(
            supplierOf(credentials), headerProvider, customAccessTokenProviderConfig("alice"));

    assertThat(bob.getBigQueryWriteClient()).isNotSameInstanceAs(alice.getBigQueryWriteClient());
    assertThat(bob.getBigQueryReadClient()).isNotSameInstanceAs(alice.getBigQueryReadClient());
    assertThat(otherAlice.getBigQueryWriteClient())
        .isSameInstanceAs(alice.getBigQueryWriteClient());
    assertThat(otherAlice.getBigQueryReadClient()).isSameInstanceAs(alice.getBigQueryReadClient());
  }

  @Test
  public void testClientsAreNotSharedAcrossDistinctSourcesOfImpersonatedCredentials()
      throws Exception {
    String target = "target@project.iam.gserviceaccount.com";
    BigQueryClientFactory poolA =
        factoryWithCredentials(
            ClientCacheKeyTest.impersonated(
                ClientCacheKeyTest.externalAccount("//iam.googleapis.com/pools/pool-a"), target));
    BigQueryClientFactory poolB =
        factoryWithCredentials(
            ClientCacheKeyTest.impersonated(
                ClientCacheKeyTest.externalAccount("//iam.googleapis.com/pools/pool-b"), target));

    assertThat(poolB.getBigQueryReadClient()).isNotSameInstanceAs(poolA.getBigQueryReadClient());
    assertThat(poolB.getBigQueryWriteClient()).isNotSameInstanceAs(poolA.getBigQueryWriteClient());
  }

  @Test
  public void testClientIsSharedWithCredentialsThatRefreshedTheirToken() {
    ServiceAccountCredentials.Builder refreshed =
        createServiceAccountCredentials("test-client-id").toBuilder();
    refreshed.setAccessToken(
        new AccessToken("refreshed-token", new Date(System.currentTimeMillis() + 3_600_000)));
    BigQueryClientFactory factory =
        factoryWithCredentials(createServiceAccountCredentials("test-client-id"));
    BigQueryClientFactory refreshedFactory = factoryWithCredentials(refreshed.build());

    assertThat(refreshedFactory.getBigQueryReadClient())
        .isSameInstanceAs(factory.getBigQueryReadClient());
    assertThat(refreshedFactory.getBigQueryWriteClient())
        .isSameInstanceAs(factory.getBigQueryWriteClient());
  }

  @Test
  public void testClientCacheKeyIsComputedInEachJvm() throws Exception {
    Field keyField = BigQueryClientFactory.class.getDeclaredField("clientCacheKey");
    assertThat(Modifier.isTransient(keyField.getModifiers())).isTrue();
    keyField.setAccessible(true);
    BigQueryConfig serializableConfig =
        mock(
            BigQueryConfig.class,
            withSettings().serializable().defaultAnswer(Answers.RETURNS_DEEP_STUBS));
    BigQueryClientFactory factory =
        new BigQueryClientFactory(
            supplierOf(GoogleCredentials.create(new AccessToken("token", null))),
            FixedHeaderProvider.create("user-agent", "test-agent"),
            serializableConfig);
    BigQueryWriteClient writeClient = factory.getBigQueryWriteClient();

    BigQueryClientFactory deserializedFactory = serializeAndDeserialize(factory);

    // The key is not serialized, as its digests are only valid in the JVM that computed them
    assertThat(keyField.get(deserializedFactory)).isNull();
    assertThat(deserializedFactory.getBigQueryWriteClient()).isSameInstanceAs(writeClient);
    assertThat(keyField.get(deserializedFactory)).isEqualTo(factory.getClientCacheKey());
    assertThat(deserializedFactory).isEqualTo(factory);
  }

  @Test
  public void testDeserializedFactoryWithImpersonatedCredentialsSharesTheClient() throws Exception {
    // For example a task running in the driver's JVM, as in local mode
    BigQueryConfig serializableConfig =
        mock(
            BigQueryConfig.class,
            withSettings().serializable().defaultAnswer(Answers.RETURNS_DEEP_STUBS));
    BigQueryClientFactory factory =
        new BigQueryClientFactory(
            supplierOf(
                ClientCacheKeyTest.impersonated(
                    GoogleCredentials.create(new AccessToken("source-token", null)),
                    "target@project.iam.gserviceaccount.com")),
            FixedHeaderProvider.create("user-agent", "test-agent"),
            serializableConfig);

    BigQueryClientFactory deserializedFactory = serializeAndDeserialize(factory);

    assertThat(deserializedFactory.getBigQueryWriteClient())
        .isSameInstanceAs(factory.getBigQueryWriteClient());
  }

  @Test
  public void testConcurrentRequestsOfEqualFactoriesShareASingleClient() throws Exception {
    int threads = 16;
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    try {
      List<Future<BigQueryReadClient>> readClients = new ArrayList<>();
      List<Future<BigQueryWriteClient>> writeClients = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        BigQueryClientFactory factory =
            new BigQueryClientFactory(
                bigQueryCredentialsSupplier,
                headerProvider,
                new TestBigQueryConfig(Optional.of("localhost:9999")));
        readClients.add(
            executor.submit(
                () -> {
                  start.await();
                  return factory.getBigQueryReadClient();
                }));
        writeClients.add(
            executor.submit(
                () -> {
                  start.await();
                  return factory.getBigQueryWriteClient();
                }));
      }
      start.countDown();

      Set<BigQueryReadClient> distinctReadClients = Sets.newIdentityHashSet();
      for (Future<BigQueryReadClient> readClient : readClients) {
        distinctReadClients.add(readClient.get(30, TimeUnit.SECONDS));
      }
      Set<BigQueryWriteClient> distinctWriteClients = Sets.newIdentityHashSet();
      for (Future<BigQueryWriteClient> writeClient : writeClients) {
        distinctWriteClients.add(writeClient.get(30, TimeUnit.SECONDS));
      }
      assertThat(distinctReadClients).hasSize(1);
      assertThat(distinctWriteClients).hasSize(1);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testEvictedClientIsShutDownOnlyOnceNoLongerUsed() throws Exception {
    BigQueryClientFactory factory =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("localhost:9999")));

    BackgroundResource evictedClientStub = evictReadClientWhileInUse(factory);

    // Once no caller references the evicted client anymore, it is shut down
    ClientCacheTest.awaitShutdown(BigQueryClientFactory.getReadClientCache(), evictedClientStub);
    assertThat(factory.getBigQueryReadClient().isShutdown()).isFalse();
  }

  @Test
  public void testShutdownAllClientsShutsDownCachedAndEvictedClients() {
    BigQueryClientFactory factory =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("localhost:9999")));
    BigQueryReadClient evictedReadClient = factory.getBigQueryReadClient();
    BigQueryClientFactory.getReadClientCache().invalidateAll();
    BigQueryReadClient readClient = factory.getBigQueryReadClient();
    BigQueryWriteClient writeClient = factory.getBigQueryWriteClient();

    // What the JVM shutdown hook does
    BigQueryClientFactory.shutdownAllClients();

    assertThat(evictedReadClient.isShutdown()).isTrue();
    assertThat(readClient.isShutdown()).isTrue();
    assertThat(writeClient.isShutdown()).isTrue();
  }

  @Test
  public void testClientShutDownByACallerIsReplaced() {
    BigQueryClientFactory factory =
        new BigQueryClientFactory(
            bigQueryCredentialsSupplier,
            headerProvider,
            new TestBigQueryConfig(Optional.of("localhost:9999")));
    BigQueryWriteClient writeClient = factory.getBigQueryWriteClient();

    writeClient.shutdown();

    BigQueryWriteClient replacement = factory.getBigQueryWriteClient();
    assertThat(replacement).isNotSameInstanceAs(writeClient);
    assertThat(replacement.isShutdown()).isFalse();
  }

  // Returns the stub of the evicted client only, so that the caller does not reference the client
  private static BackgroundResource evictReadClientWhileInUse(BigQueryClientFactory factory) {
    // For example a client serving a ReadRows stream
    BigQueryReadClient inUse = factory.getBigQueryReadClient();

    BigQueryClientFactory.getReadClientCache().invalidateAll();

    // Eviction does not break the work in progress, and new requests get a new client
    assertThat(inUse.isShutdown()).isFalse();
    BigQueryReadClient replacement = factory.getBigQueryReadClient();
    assertThat(replacement).isNotSameInstanceAs(inUse);
    assertThat(inUse.isShutdown()).isFalse();
    return inUse.getStub();
  }

  private BigQueryClientFactory factoryWithCredentials(Credentials credentials) {
    return new BigQueryClientFactory(
        supplierOf(credentials),
        headerProvider,
        new TestBigQueryConfig(Optional.of("localhost:9999")));
  }

  private static BigQueryCredentialsSupplier supplierOf(Credentials credentials) {
    BigQueryCredentialsSupplier supplier = mock(BigQueryCredentialsSupplier.class);
    when(supplier.getCredentials()).thenReturn(credentials);
    when(supplier.getUniverseDomain()).thenReturn(Credentials.GOOGLE_DEFAULT_UNIVERSE);
    return supplier;
  }

  private BigQueryConfig customAccessTokenProviderConfig(String userName) {
    BigQueryConfig config = mock(BigQueryConfig.class);
    when(config.getBigQueryProxyConfig()).thenReturn(bigQueryProxyConfig);
    when(config.getChannelPoolSize()).thenReturn(1);
    when(config.getAccessTokenProviderFQCN())
        .thenReturn(Optional.of(ClientCacheKeyTest.TestAccessTokenProvider.class.getName()));
    when(config.getLoggedInUserName()).thenReturn(userName);
    return config;
  }

  private static BigQueryClientFactory serializeAndDeserialize(BigQueryClientFactory factory)
      throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(factory);
    }
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (BigQueryClientFactory) in.readObject();
    }
  }

  private ServiceAccountCredentials createServiceAccountCredentials(String clientId) {
    return ServiceAccountCredentials.newBuilder()
        .setClientId(clientId)
        .setClientEmail(CLIENT_EMAIL)
        .setPrivateKey(privateKey)
        .setPrivateKeyId(PRIVATE_KEY_ID)
        .setScopes(SCOPES)
        .setServiceAccountUser(USER)
        .setProjectId(PROJECT_ID)
        .build();
  }

  private static class TestProxyConfig implements BigQueryProxyConfig {

    private final Optional<URI> proxyUri;
    private final Optional<String> proxyUsername;
    private final Optional<String> proxyPassword;

    TestProxyConfig(
        Optional<URI> proxyUri, Optional<String> proxyUsername, Optional<String> proxyPassword) {
      this.proxyUri = proxyUri;
      this.proxyUsername = proxyUsername;
      this.proxyPassword = proxyPassword;
    }

    @Override
    public Optional<URI> getProxyUri() {
      return proxyUri;
    }

    @Override
    public Optional<String> getProxyUsername() {
      return proxyUsername;
    }

    @Override
    public Optional<String> getProxyPassword() {
      return proxyPassword;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof TestProxyConfig)) {
        return false;
      }
      TestProxyConfig that = (TestProxyConfig) o;
      return Objects.equal(proxyUri, that.proxyUri)
          && Objects.equal(proxyUsername, that.proxyUsername)
          && Objects.equal(proxyPassword, that.proxyPassword);
    }

    @Override
    public int hashCode() {
      return Objects.hashCode(proxyUri, proxyUsername, proxyPassword);
    }
  }

  private class TestBigQueryConfig implements BigQueryConfig {

    private final Optional<String> bigQueryStorageGrpcEndpoint;
    private final int channelPoolSize;
    private final BigQueryProxyConfig proxyConfig;
    private final Optional<Integer> flowControlWindowBytes;

    TestBigQueryConfig(Optional<String> bigQueryStorageGrpcEndpoint) {
      this(bigQueryStorageGrpcEndpoint, 1);
    }

    TestBigQueryConfig(Optional<String> bigQueryStorageGrpcEndpoint, int channelPoolSize) {
      this(bigQueryStorageGrpcEndpoint, channelPoolSize, bigQueryProxyConfig, Optional.of(2 << 20));
    }

    TestBigQueryConfig(
        Optional<String> bigQueryStorageGrpcEndpoint,
        int channelPoolSize,
        BigQueryProxyConfig proxyConfig,
        Optional<Integer> flowControlWindowBytes) {
      this.bigQueryStorageGrpcEndpoint = bigQueryStorageGrpcEndpoint;
      this.channelPoolSize = channelPoolSize;
      this.proxyConfig = proxyConfig;
      this.flowControlWindowBytes = flowControlWindowBytes;
    }

    @Override
    public Optional<String> getAccessTokenProviderFQCN() {
      return Optional.empty();
    }

    @Override
    public Optional<String> getAccessTokenProviderConfig() {
      return Optional.empty();
    }

    @Override
    public Optional<String> getCredentialsKey() {
      return Optional.empty();
    }

    @Override
    public Optional<String> getCredentialsFile() {
      return Optional.empty();
    }

    @Override
    public String getLoggedInUserName() {
      return null;
    }

    @Override
    public Set<String> getLoggedInUserGroups() {
      return null;
    }

    @Override
    public Optional<Map<String, String>> getImpersonationServiceAccountsForUsers() {
      return Optional.empty();
    }

    @Override
    public Optional<Map<String, String>> getImpersonationServiceAccountsForGroups() {
      return Optional.empty();
    }

    @Override
    public Optional<String> getImpersonationServiceAccount() {
      return Optional.empty();
    }

    @Override
    public Optional<String> getAccessToken() {
      return Optional.empty();
    }

    @Override
    public String getParentProjectId() {
      return null;
    }

    @Override
    public Optional<String> getCatalogProjectId() {
      return Optional.empty();
    }

    @Override
    public Optional<String> getCatalogLocation() {
      return Optional.empty();
    }

    @Override
    public boolean useParentProjectForMetadataOperations() {
      return false;
    }

    @Override
    public boolean isViewsEnabled() {
      return false;
    }

    @Override
    public Optional<String> getMaterializationProject() {
      return Optional.empty();
    }

    @Override
    public Optional<String> getMaterializationDataset() {
      return Optional.empty();
    }

    @Override
    public int getBigQueryClientConnectTimeout() {
      return 0;
    }

    @Override
    public int getBigQueryClientReadTimeout() {
      return 0;
    }

    @Override
    public RetrySettings getBigQueryClientRetrySettings() {
      return null;
    }

    @Override
    public BigQueryProxyConfig getBigQueryProxyConfig() {
      return proxyConfig;
    }

    @Override
    public Optional<String> getBigQueryStorageGrpcEndpoint() {
      return bigQueryStorageGrpcEndpoint;
    }

    @Override
    public Optional<String> getBigQueryHttpEndpoint() {
      return Optional.empty();
    }

    @Override
    public int getCacheExpirationTimeInMinutes() {
      return 0;
    }

    @Override
    public ImmutableMap<String, String> getBigQueryJobLabels() {
      return ImmutableMap.<String, String>of();
    }

    @Override
    public Optional<Long> getCreateReadSessionTimeoutInSeconds() {
      return Optional.empty();
    }

    @Override
    public int getChannelPoolSize() {
      return channelPoolSize;
    }

    @Override
    public Optional<Integer> getFlowControlWindowBytes() {
      return flowControlWindowBytes;
    }

    @Override
    public Priority getQueryJobPriority() {
      return Priority.INTERACTIVE;
    }

    @Override
    public long getBigQueryJobTimeoutInMinutes() {
      return 6 * 60;
    }

    @Override
    public Optional<ImmutableList<String>> getCredentialsScopes() {
      return Optional.empty();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof TestBigQueryConfig)) {
        return false;
      }
      TestBigQueryConfig that = (TestBigQueryConfig) o;
      return Objects.equal(bigQueryStorageGrpcEndpoint, that.bigQueryStorageGrpcEndpoint);
    }

    @Override
    public int hashCode() {
      return Objects.hashCode(bigQueryStorageGrpcEndpoint);
    }
  }
}
