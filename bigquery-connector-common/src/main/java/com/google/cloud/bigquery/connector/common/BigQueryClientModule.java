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

import com.google.api.gax.rpc.HeaderProvider;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.http.HttpTransportOptions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Binder;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public class BigQueryClientModule implements com.google.inject.Module {

  private static final int DESTINATION_TABLE_CACHE_MAX_SIZE = 1000;

  @Provides
  @Singleton
  public static HeaderProvider createHeaderProvider(
      BigQueryConfig config, UserAgentProvider userAgentProvider) {
    return HttpUtil.createHeaderProvider(config, userAgentProvider.getUserAgent());
  }

  @Override
  public void configure(Binder binder) {
    // BigQuery related
    binder.bind(BigQueryClientFactory.class).in(Scopes.SINGLETON);
    binder
        .bind(BigQueryTracerFactory.class)
        .toInstance(new LoggingBigQueryTracerFactory(/*Log every 2^14 batches*/ 14));
  }

  @Provides
  @Singleton
  public BigQueryCredentialsSupplier provideBigQueryCredentialsSupplier(BigQueryConfig config) {
    BigQueryProxyConfig proxyConfig = config.getBigQueryProxyConfig();
    return new BigQueryCredentialsSupplier(
        config.getAccessTokenProviderFQCN(),
        config.getAccessTokenProviderConfig(),
        config.getAccessToken(),
        config.getCredentialsKey(),
        config.getCredentialsFile(),
        config.getLoggedInUserName(),
        config.getLoggedInUserGroups(),
        config.getImpersonationServiceAccountsForUsers(),
        config.getImpersonationServiceAccountsForGroups(),
        config.getImpersonationServiceAccount(),
        config.getCredentialsScopes(),
        proxyConfig.getProxyUri(),
        proxyConfig.getProxyUsername(),
        proxyConfig.getProxyPassword(),
        config.getAllowedAccessTokenProviders());
  }

  /**
   * @deprecated {@link BigQueryClient} now keeps materialized query results in its own cache, keyed
   *     by caller identity, and no longer uses this one. Kept for compatibility, it returns a cache
   *     that is local to the injector.
   */
  @Deprecated
  @Provides
  @Singleton
  public Cache<String, TableInfo> provideDestinationTableCache(BigQueryConfig config) {
    return CacheBuilder.newBuilder()
        .expireAfterWrite(config.getCacheExpirationTimeInMinutes(), TimeUnit.MINUTES)
        .maximumSize(DESTINATION_TABLE_CACHE_MAX_SIZE)
        .build();
  }

  @Provides
  @Singleton
  public BigQueryClient provideBigQueryClient(
      BigQueryConfig config,
      HeaderProvider headerProvider,
      BigQueryCredentialsSupplier bigQueryCredentialsSupplier,
      EnvironmentContext environmentContext,
      BigQueryJobCompletionListener jobCompletionListener) {
    BigQueryOptions.Builder options =
        BigQueryOptions.newBuilder()
            .setHeaderProvider(headerProvider)
            .setProjectId(config.getCatalogProjectId().orElse(config.getParentProjectId()))
            .setCredentials(bigQueryCredentialsSupplier.getCredentials())
            .setRetrySettings(config.getBigQueryClientRetrySettings())
            .setUniverseDomain(bigQueryCredentialsSupplier.getUniverseDomain());

    config.getCatalogLocation().ifPresent(options::setLocation);

    HttpTransportOptions.Builder httpTransportOptionsBuilder =
        HttpTransportOptions.newBuilder()
            .setConnectTimeout(config.getBigQueryClientConnectTimeout())
            .setReadTimeout(config.getBigQueryClientReadTimeout());
    BigQueryProxyConfig proxyConfig = config.getBigQueryProxyConfig();
    if (proxyConfig.getProxyUri().isPresent()) {
      httpTransportOptionsBuilder.setHttpTransportFactory(
          BigQueryProxyTransporterBuilder.createHttpTransportFactory(
              proxyConfig.getProxyUri(),
              proxyConfig.getProxyUsername(),
              proxyConfig.getProxyPassword()));
    }

    config.getBigQueryHttpEndpoint().ifPresent(options::setHost);

    options.setTransportOptions(httpTransportOptionsBuilder.build());
    ImmutableMap<String, String> bigQueryJobLabels =
        ImmutableMap.<String, String>builder()
            .putAll(environmentContext.getBigQueryJobLabels())
            .putAll(config.getBigQueryJobLabels())
            .build();
    return new BigQueryClient(
        options.build().getService(),
        config.getMaterializationProject(),
        config.getMaterializationDataset(),
        config.isAlwaysUseAnonymousMaterializationDataset(),
        bigQueryJobLabels,
        config.getQueryJobPriority(),
        Optional.of(jobCompletionListener),
        config.getBigQueryJobTimeoutInMinutes(),
        bigQueryCredentialsSupplier.getCallerIdentity(),
        config.getCacheExpirationTimeInMinutes());
  }

  /**
   * @deprecated The destination table cache is no longer used, use {@link
   *     #provideBigQueryClient(BigQueryConfig, HeaderProvider, BigQueryCredentialsSupplier,
   *     EnvironmentContext, BigQueryJobCompletionListener)}.
   */
  @Deprecated
  public BigQueryClient provideBigQueryClient(
      BigQueryConfig config,
      HeaderProvider headerProvider,
      BigQueryCredentialsSupplier bigQueryCredentialsSupplier,
      Cache<String, TableInfo> destinationTableCache,
      EnvironmentContext environmentContext,
      BigQueryJobCompletionListener jobCompletionListener) {
    return provideBigQueryClient(
        config,
        headerProvider,
        bigQueryCredentialsSupplier,
        environmentContext,
        jobCompletionListener);
  }
}
