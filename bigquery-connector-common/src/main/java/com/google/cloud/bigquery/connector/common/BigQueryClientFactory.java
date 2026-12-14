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

import com.google.api.core.ApiFunction;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.grpc.ChannelPoolSettings;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.HeaderProvider;
import com.google.api.gax.rpc.UnaryCallSettings;
import com.google.auth.Credentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BigQueryReadSettings;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteSettings;
import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.inject.Inject;
import io.grpc.ManagedChannelBuilder;
import io.grpc.netty.NettyChannelBuilder;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.Calendar;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.bp.Duration;

/**
 * Since Guice recommends to avoid injecting closeable resources (see
 * https://github.com/google/guice/wiki/Avoid-Injecting-Closable-Resources), this factory creates
 * and caches clients and also closes them during JVM shutdown.
 *
 * <p>The clients are cached in bounded JVM-wide caches, and shared by all the factories with the
 * same {@link ClientCacheKey}, so that distinct credentials never share a client. Callers must not
 * close the returned clients. A client evicted from a cache is only shut down once no caller uses
 * it anymore, see {@link ClientCache}.
 */
public class BigQueryClientFactory implements Serializable {

  private static final long serialVersionUID = 7960760163401041247L;

  private static final Logger log = LoggerFactory.getLogger(BigQueryClientFactory.class);

  // The limits of each client cache. A JVM usually needs a few clients, one per distinct
  // credentials and settings. These generous limits only matter when the credentials keep changing,
  // for example with short-lived access tokens or many users.
  private static final int MAX_CACHED_CLIENTS = 256;
  private static final long CLIENT_IDLE_TIMEOUT_MINUTES = 60;

  private static final ClientCache<ClientCacheKey, ReadClientEntry> readClientCache =
      new ClientCache<>(
          MAX_CACHED_CLIENTS,
          CLIENT_IDLE_TIMEOUT_MINUTES,
          TimeUnit.MINUTES,
          Ticker.systemTicker(),
          entry -> entry.client,
          entry -> entry.client.getStub());
  private static final ClientCache<ClientCacheKey, BigQueryWriteClient> writeClientCache =
      new ClientCache<>(
          MAX_CACHED_CLIENTS,
          CLIENT_IDLE_TIMEOUT_MINUTES,
          TimeUnit.MINUTES,
          Ticker.systemTicker(),
          client -> client,
          BigQueryWriteClient::getStub);
  private static final AtomicBoolean shutdownHookRegistered = new AtomicBoolean();

  // using the user agent as HeaderProvider is not serializable
  private final HeaderProvider headerProvider;
  private final BigQueryConfig bqConfig;

  // GoogleCredentials are not compatible with Kryo serialization, so we serialize and deserialize
  // when needed
  private final byte[] serializedCredentials;
  private transient volatile Credentials credentials;
  // Computed in each JVM, as its digests can only be compared within the JVM that computed them
  private transient volatile ClientCacheKey clientCacheKey;

  private String universeDomain;

  @Inject
  public BigQueryClientFactory(
      BigQueryCredentialsSupplier bigQueryCredentialsSupplier,
      HeaderProvider headerProvider,
      BigQueryConfig bqConfig) {
    // using Guava's optional as it is serializable
    this.credentials = bigQueryCredentialsSupplier.getCredentials();
    this.universeDomain = bigQueryCredentialsSupplier.getUniverseDomain();
    this.serializedCredentials = BigQueryUtil.getCredentialsByteArray(credentials);
    this.headerProvider = headerProvider;
    this.bqConfig = bqConfig;
  }

  public BigQueryReadClient getBigQueryReadClient() {
    return getReadClientEntry().client;
  }

  /**
   * Returns the selector that assigns ReadRows streams to the channels of the client returned by
   * {@link #getBigQueryReadClient()}, creating the client if needed.
   */
  public ReadRowsChannelSelector getReadRowsChannelSelector() {
    // If the client was evicted from the cache since getBigQueryReadClient() returned it, this
    // returns the selector of the new client. Channel affinities wrap around the size of a channel
    // pool, so this only affects how evenly the streams are spread.
    return getReadClientEntry().selector;
  }

  /**
   * Returns the shared per-session throughput tracker for ReadRows streams using the client
   * returned by {@link #getBigQueryReadClient()}, creating the client if needed.
   */
  ReadRowsThroughputStats getReadRowsThroughputStats() {
    return getReadClientEntry().throughputStats;
  }

  public BigQueryWriteClient getBigQueryWriteClient() {
    return writeClientCache.get(
        getClientCacheKey(),
        () -> {
          registerShutdownHook();
          return createBigQueryWriteClient(this.bqConfig.getBigQueryStorageGrpcEndpoint());
        });
  }

  private ReadClientEntry getReadClientEntry() {
    return readClientCache.get(
        getClientCacheKey(),
        () -> {
          registerShutdownHook();
          int channelPoolSize = this.bqConfig.getChannelPoolSize();
          // Created together with the read client, so that the number of channels matches the
          // client's channel pool.
          ReadRowsChannelSelector selector = new ReadRowsChannelSelector(channelPoolSize);
          ReadRowsThroughputStats throughputStats = new ReadRowsThroughputStats();
          BigQueryReadClient bigQueryReadClient =
              createBigQueryReadClient(
                  this.bqConfig.getBigQueryStorageGrpcEndpoint(),
                  channelPoolSize,
                  this.bqConfig.getFlowControlWindowBytes());
          return new ReadClientEntry(bigQueryReadClient, selector, throughputStats);
        });
  }

  /** Two factories are equal if and only if they share the same clients. */
  @Override
  public int hashCode() {
    return getClientCacheKey().hashCode();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof BigQueryClientFactory)) {
      return false;
    }
    return getClientCacheKey().equals(((BigQueryClientFactory) o).getClientCacheKey());
  }

  @VisibleForTesting
  ClientCacheKey getClientCacheKey() {
    ClientCacheKey key = clientCacheKey;
    if (key == null) {
      // Computed from the serialized credentials, like the credentials of a deserialized factory,
      // so that the factories deserialized in the JVM that created this one share its clients.
      // Concurrent callers may each compute the key, which is harmless as the keys are equal.
      key =
          ClientCacheKey.create(deserializeCredentials(), universeDomain, headerProvider, bqConfig);
      clientCacheKey = key;
    }
    return key;
  }

  @VisibleForTesting
  Credentials getCredentials() {
    if (credentials == null) {
      synchronized (this) {
        if (credentials == null) {
          credentials = deserializeCredentials();
        }
      }
    }
    return credentials;
  }

  private Credentials deserializeCredentials() {
    Credentials deserializedCredentials =
        BigQueryUtil.getCredentialsFromByteArray(serializedCredentials);
    if (deserializedCredentials instanceof ImpersonatedCredentials) {
      // ImpersonatedCredentials does not serialize the internal calendar object, so we're
      // mimicking the builder's behaviour
      deserializedCredentials =
          ((ImpersonatedCredentials) deserializedCredentials)
              .createWithCustomCalendar(Calendar.getInstance());
    }
    return deserializedCredentials;
  }

  private BigQueryReadClient createBigQueryReadClient(
      Optional<String> endpoint, int channelPoolSize, Optional<Integer> flowControlWindow) {
    try {
      InstantiatingGrpcChannelProvider.Builder transportBuilder = createTransportBuilder(endpoint);
      log.info("Channel pool size set to {}", channelPoolSize);
      transportBuilder.setChannelPoolSettings(ChannelPoolSettings.staticallySized(channelPoolSize));
      if (flowControlWindow.isPresent()) {
        int flowControlWindowBytes = flowControlWindow.get();
        ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> channelConfigurator =
            (ManagedChannelBuilder channelBuilder) -> {
              if (channelBuilder instanceof NettyChannelBuilder) {
                log.info("Flow control window for netty set to {} bytes", flowControlWindowBytes);
                return ((NettyChannelBuilder) channelBuilder)
                    .flowControlWindow(flowControlWindowBytes);
              } else {
                log.info("Flow control window configured but underlying channel is not Netty");
              }
              return channelBuilder;
            };

        composeChannelConfigurator(transportBuilder, channelConfigurator);
      }
      BigQueryReadSettings.Builder clientSettings =
          BigQueryReadSettings.newBuilder()
              .setTransportChannelProvider(transportBuilder.build())
              .setCredentialsProvider(FixedCredentialsProvider.create(getCredentials()))
              .setUniverseDomain(universeDomain);

      bqConfig
          .getCreateReadSessionTimeoutInSeconds()
          .ifPresent(
              timeoutInSeconds -> {
                // Setting the read session timeout only if the user provided one using options or
                // using the default timeout
                UnaryCallSettings.Builder<CreateReadSessionRequest, ReadSession>
                    createReadSessionSettings =
                        clientSettings.getStubSettingsBuilder().createReadSessionSettings();
                Duration timeout = Duration.ofSeconds(timeoutInSeconds);
                createReadSessionSettings.setRetrySettings(
                    createReadSessionSettings
                        .getRetrySettings()
                        .toBuilder()
                        .setInitialRpcTimeout(timeout)
                        .setMaxRpcTimeout(timeout)
                        .setTotalTimeout(timeout)
                        .build());
              });
      return BigQueryReadClient.create(clientSettings.build());
    } catch (IOException e) {
      throw new UncheckedIOException("Error creating BigQueryStorageReadClient", e);
    }
  }

  private BigQueryWriteClient createBigQueryWriteClient(Optional<String> endpoint) {
    try {
      InstantiatingGrpcChannelProvider.Builder transportBuilder = createTransportBuilder(endpoint);
      BigQueryWriteSettings.Builder clientSettings =
          BigQueryWriteSettings.newBuilder()
              .setTransportChannelProvider(transportBuilder.build())
              .setCredentialsProvider(FixedCredentialsProvider.create(getCredentials()))
              .setUniverseDomain(universeDomain);
      return BigQueryWriteClient.create(clientSettings.build());
    } catch (IOException e) {
      throw new BigQueryConnectorException("Error creating BigQueryWriteClient", e);
    }
  }

  private InstantiatingGrpcChannelProvider.Builder createTransportBuilder(
      Optional<String> endpoint) {

    InstantiatingGrpcChannelProvider.Builder transportBuilder =
        BigQueryReadSettings.defaultGrpcTransportProviderBuilder()
            .setHeaderProvider(headerProvider);
    setProxyConfig(transportBuilder);
    endpoint.ifPresent(
        e -> {
          log.info("Overriding endpoint to: ", e);
          transportBuilder.setEndpoint(e);
        });
    return transportBuilder;
  }

  private void setProxyConfig(InstantiatingGrpcChannelProvider.Builder transportBuilder) {
    BigQueryProxyConfig proxyConfig = bqConfig.getBigQueryProxyConfig();
    if (proxyConfig != null && proxyConfig.getProxyUri().isPresent()) {
      composeChannelConfigurator(
          transportBuilder,
          BigQueryProxyTransporterBuilder.createGrpcChannelConfigurator(
              proxyConfig.getProxyUri(),
              proxyConfig.getProxyUsername(),
              proxyConfig.getProxyPassword()));
    }
  }

  @VisibleForTesting
  static void composeChannelConfigurator(
      InstantiatingGrpcChannelProvider.Builder transportBuilder,
      ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> additionalConfigurator) {
    if (additionalConfigurator == null) {
      return;
    }
    ApiFunction<ManagedChannelBuilder, ManagedChannelBuilder> existingConfigurator =
        transportBuilder.getChannelConfigurator();
    if (existingConfigurator == null) {
      transportBuilder.setChannelConfigurator(additionalConfigurator);
    } else {
      transportBuilder.setChannelConfigurator(
          channelBuilder ->
              additionalConfigurator.apply(existingConfigurator.apply(channelBuilder)));
    }
  }

  private static void registerShutdownHook() {
    if (shutdownHookRegistered.compareAndSet(false, true)) {
      try {
        // A single hook for all the clients, rather than one per client
        Runtime.getRuntime()
            .addShutdownHook(
                new Thread(
                    BigQueryClientFactory::shutdownAllClients, "bigquery-client-factory-shutdown"));
      } catch (IllegalStateException | SecurityException e) {
        // The JVM is already shutting down or hook registration is restricted
        log.debug("Could not register the shutdown hook of the BigQuery Storage clients", e);
      }
    }
  }

  /** Shuts down all the clients created by this class, including the evicted ones still in use. */
  @VisibleForTesting
  static void shutdownAllClients() {
    readClientCache.shutdownAll();
    writeClientCache.shutdownAll();
  }

  @VisibleForTesting
  static ClientCache<ClientCacheKey, ReadClientEntry> getReadClientCache() {
    return readClientCache;
  }

  /**
   * A cached read client, together with the selector of the channels of its pool and the shared
   * per-session throughput tracker for slow-stream detection.
   */
  @VisibleForTesting
  static final class ReadClientEntry {
    final BigQueryReadClient client;
    final ReadRowsChannelSelector selector;
    final ReadRowsThroughputStats throughputStats;

    ReadClientEntry(
        BigQueryReadClient client,
        ReadRowsChannelSelector selector,
        ReadRowsThroughputStats throughputStats) {
      this.client = client;
      this.selector = selector;
      this.throughputStats = throughputStats;
    }
  }
}
