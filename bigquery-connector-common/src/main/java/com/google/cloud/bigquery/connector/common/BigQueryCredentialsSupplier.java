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

import static com.google.cloud.bigquery.connector.common.BigQueryUtil.createVerifiedInstance;
import static com.google.cloud.bigquery.connector.common.BigQueryUtil.verifySerialization;

import com.google.api.client.util.Base64;
import com.google.auth.Credentials;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BigQueryCredentialsSupplier {
  private final Credentials credentials;
  private final Optional<String> impersonatedServiceAccount;
  private final Supplier<Optional<BigQueryCallerIdentity>> callerIdentity;
  public static final String CLOUD_PLATFORM_SCOPE =
      "https://www.googleapis.com/auth/cloud-platform";

  private static final Logger log = LoggerFactory.getLogger(BigQueryCredentialsSupplier.class);

  public BigQueryCredentialsSupplier(
      Optional<String> accessTokenProviderFQCN,
      Optional<String> accessTokenProviderConfig,
      Optional<String> accessToken,
      Optional<String> credentialsKey,
      Optional<String> credentialsFile,
      String loggedInUserName,
      Set<String> loggedInUserGroups,
      Optional<Map<String, String>> impersonationServiceAccountsForUsers,
      Optional<Map<String, String>> impersonationServiceAccountsForGroups,
      Optional<String> impersonationServiceAccount,
      Optional<ImmutableList<String>> credentialsScopes,
      Optional<URI> proxyUri,
      Optional<String> proxyUsername,
      Optional<String> proxyPassword) {
    this(
        accessTokenProviderFQCN,
        accessTokenProviderConfig,
        accessToken,
        credentialsKey,
        credentialsFile,
        loggedInUserName,
        loggedInUserGroups,
        impersonationServiceAccountsForUsers,
        impersonationServiceAccountsForGroups,
        impersonationServiceAccount,
        credentialsScopes,
        proxyUri,
        proxyUsername,
        proxyPassword,
        Optional.empty());
  }

  public BigQueryCredentialsSupplier(
      Optional<String> accessTokenProviderFQCN,
      Optional<String> accessTokenProviderConfig,
      Optional<String> accessToken,
      Optional<String> credentialsKey,
      Optional<String> credentialsFile,
      String loggedInUserName,
      Set<String> loggedInUserGroups,
      Optional<Map<String, String>> impersonationServiceAccountsForUsers,
      Optional<Map<String, String>> impersonationServiceAccountsForGroups,
      Optional<String> impersonationServiceAccount,
      Optional<ImmutableList<String>> credentialsScopes,
      Optional<URI> proxyUri,
      Optional<String> proxyUsername,
      Optional<String> proxyPassword,
      Optional<Set<String>> allowedAccessTokenProviders) {
    GoogleCredentials credentials;
    Optional<Set<String>> effectiveAllowlist =
        allowedAccessTokenProviders.map(ImmutableSet::copyOf);
    Optional<String> effectiveAccessTokenProviderFQCN =
        resolveEffectiveAccessTokenProviderFQCN(accessTokenProviderFQCN, accessTokenProviderConfig);
    if (effectiveAccessTokenProviderFQCN.isPresent()) {
      String providerFQCN = effectiveAccessTokenProviderFQCN.get();
      AccessTokenProvider accessTokenProvider =
          effectiveAllowlist
              .map(
                  allowlist ->
                      accessTokenProviderConfig
                          .map(
                              config ->
                                  createVerifiedInstance(
                                      providerFQCN, AccessTokenProvider.class, allowlist, config))
                          .orElseGet(
                              () ->
                                  createVerifiedInstance(
                                      providerFQCN, AccessTokenProvider.class, allowlist)))
              .orElseGet(
                  () ->
                      accessTokenProviderConfig
                          .map(
                              config ->
                                  createVerifiedInstance(
                                      providerFQCN, AccessTokenProvider.class, config))
                          .orElseGet(
                              () ->
                                  createVerifiedInstance(providerFQCN, AccessTokenProvider.class)));
      credentials = new AccessTokenProviderCredentials(verifySerialization(accessTokenProvider));
    } else if (accessToken.isPresent()) {
      credentials = createCredentialsFromAccessToken(accessToken.get());
    } else if (credentialsKey.isPresent()) {
      credentials =
          createCredentialsFromKey(credentialsKey.get(), proxyUri, proxyUsername, proxyPassword);
    } else if (credentialsFile.isPresent()) {
      credentials =
          createCredentialsFromFile(credentialsFile.get(), proxyUri, proxyUsername, proxyPassword);
    } else {
      credentials = createDefaultCredentials();
    }
    this.impersonatedServiceAccount =
        resolveServiceAccountToImpersonate(
            loggedInUserName,
            loggedInUserGroups,
            impersonationServiceAccountsForUsers,
            impersonationServiceAccountsForGroups,
            impersonationServiceAccount);
    Optional<GoogleCredentials> impersonatedCredentials =
        createCredentialsFromImpersonation(
            this.impersonatedServiceAccount,
            (GoogleCredentials) credentials,
            proxyUri,
            proxyUsername,
            proxyPassword);
    credentials = impersonatedCredentials.orElse(credentials);
    this.credentials = credentialsScopes.map(credentials::createScoped).orElse(credentials);
    // Derived now so that no inline secret has to be kept. The universe domain and the quota
    // project come from the credentials, and are only resolved when the identity is first needed.
    Optional<BigQueryCallerIdentity> identityFromOptions =
        BigQueryCallerIdentity.create(
            accessTokenProviderFQCN,
            accessTokenProviderConfig,
            accessToken,
            credentialsKey,
            credentialsFile,
            this.impersonatedServiceAccount,
            credentialsScopes,
            Optional.empty(),
            Optional.empty());
    this.callerIdentity =
        Suppliers.memoize(
            () ->
                identityFromOptions.map(
                    identity ->
                        identity.withCredentialsMetadata(
                            Optional.ofNullable(getUniverseDomain()), getQuotaProjectId())));
  }

  /**
   * Returns the class name of the {@link AccessTokenProvider} to use: the configured one, or {@link
   * FileCredentialsAccessTokenProvider} if only its configuration is set.
   */
  static Optional<String> resolveEffectiveAccessTokenProviderFQCN(
      Optional<String> accessTokenProviderFQCN, Optional<String> accessTokenProviderConfig) {
    return accessTokenProviderFQCN.isPresent()
        ? accessTokenProviderFQCN
        : (accessTokenProviderConfig.isPresent()
            ? Optional.of(FileCredentialsAccessTokenProvider.class.getName())
            : Optional.empty());
  }

  /**
   * Returns the service account to impersonate: the one mapped to the user, else the one mapped to
   * one of the user's groups, else the global one. Empty or blank values are rejected.
   */
  static Optional<String> resolveServiceAccountToImpersonate(
      String loggedInUserName,
      Set<String> loggedInUserGroups,
      Optional<Map<String, String>> impersonationServiceAccountsForUsers,
      Optional<Map<String, String>> impersonationServiceAccountsForGroups,
      Optional<String> impersonationServiceAccount) {
    validateImpersonationServiceAccounts(
        impersonationServiceAccountsForUsers,
        impersonationServiceAccountsForGroups,
        impersonationServiceAccount);
    return Stream.of(
            () ->
                getServiceAccountToImpersonateByKeys(
                    impersonationServiceAccountsForUsers,
                    Optional.ofNullable(loggedInUserName)
                        .map(ImmutableList::of)
                        .orElseGet(ImmutableList::of)),
            () ->
                getServiceAccountToImpersonateByKeys(
                    impersonationServiceAccountsForGroups,
                    Optional.ofNullable(loggedInUserGroups).orElse(new HashSet<>())),
            (Supplier<Optional<String>>) () -> impersonationServiceAccount)
        .map(Supplier::get)
        .filter(Optional::isPresent)
        .map(Optional::get)
        .findFirst();
  }

  private static GoogleCredentials createCredentialsFromAccessToken(String accessToken) {
    return GoogleCredentials.create(new AccessToken(accessToken, null));
  }

  private static Optional<GoogleCredentials> createCredentialsFromImpersonation(
      Optional<String> serviceAccountToImpersonate,
      GoogleCredentials sourceCredentials,
      Optional<URI> proxyUri,
      Optional<String> proxyUsername,
      Optional<String> proxyPassword) {
    HttpTransportFactory httpTransportFactory =
        BigQueryProxyTransporterBuilder.createHttpTransportFactory(
            proxyUri, proxyUsername, proxyPassword);
    return serviceAccountToImpersonate.map(
        sa ->
            ImpersonatedCredentials.newBuilder()
                .setSourceCredentials(sourceCredentials)
                .setTargetPrincipal(sa)
                .setScopes(ImmutableList.of(CLOUD_PLATFORM_SCOPE))
                .setHttpTransportFactory(httpTransportFactory)
                .build());
  }

  private static void validateImpersonationServiceAccounts(
      Optional<Map<String, String>> impersonationServiceAccountsForUsers,
      Optional<Map<String, String>> impersonationServiceAccountsForGroups,
      Optional<String> impersonationServiceAccount) {
    if (impersonationServiceAccount.isPresent()
        && impersonationServiceAccount.get().trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Impersonation service account must not be empty or blank.");
    }
    validateImpersonationMapping(impersonationServiceAccountsForUsers, "user");
    validateImpersonationMapping(impersonationServiceAccountsForGroups, "group");
  }

  private static void validateImpersonationMapping(
      Optional<Map<String, String>> mapping, String targetType) {
    if (!mapping.isPresent()) {
      return;
    }
    for (Map.Entry<String, String> entry : mapping.get().entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key == null || key.trim().isEmpty()) {
        throw new IllegalArgumentException(
            String.format("Impersonation %s name must be non-empty.", targetType));
      }
      if (value == null || value.trim().isEmpty()) {
        throw new IllegalArgumentException(
            String.format(
                "Impersonation service account for %s '%s' must not be empty or blank.",
                targetType, key));
      }
    }
  }

  private static Optional<String> getServiceAccountToImpersonateByKeys(
      Optional<Map<String, String>> serviceAccountMapping, Collection<String> keys) {
    return serviceAccountMapping.flatMap(
        mapping ->
            mapping.entrySet().stream()
                .filter(e -> keys.contains(e.getKey()))
                .map(Map.Entry::getValue)
                .findFirst());
  }

  private static GoogleCredentials createCredentialsFromKey(
      String key,
      Optional<URI> proxyUri,
      Optional<String> proxyUsername,
      Optional<String> proxyPassword) {
    try {
      if (proxyUri.isPresent()) {
        HttpTransportFactory httpTransportFactory =
            BigQueryProxyTransporterBuilder.createHttpTransportFactory(
                proxyUri, proxyUsername, proxyPassword);
        return GoogleCredentials.fromStream(
            new ByteArrayInputStream(Base64.decodeBase64(key)), httpTransportFactory);
      } else {
        return GoogleCredentials.fromStream(new ByteArrayInputStream(Base64.decodeBase64(key)));
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create Credentials from key", e);
    }
  }

  private static GoogleCredentials createCredentialsFromFile(
      String file,
      Optional<URI> proxyUri,
      Optional<String> proxyUsername,
      Optional<String> proxyPassword) {
    try (FileInputStream fis = new FileInputStream(file)) {
      if (proxyUri.isPresent()) {
        HttpTransportFactory httpTransportFactory =
            BigQueryProxyTransporterBuilder.createHttpTransportFactory(
                proxyUri, proxyUsername, proxyPassword);
        return GoogleCredentials.fromStream(fis, httpTransportFactory);
      } else {
        return GoogleCredentials.fromStream(fis);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create Credentials from file", e);
    }
  }

  public static GoogleCredentials createDefaultCredentials() {
    try {
      return GoogleCredentials.getApplicationDefault();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create default Credentials", e);
    }
  }

  public Credentials getCredentials() {
    return credentials;
  }

  /**
   * Returns the identity of the principal these credentials authenticate as, used to scope shared
   * caches. Empty if it cannot be determined (for example with a custom {@link
   * AccessTokenProvider}), in which case shared caches must not be used.
   */
  public Optional<BigQueryCallerIdentity> getCallerIdentity() {
    return callerIdentity.get();
  }

  /** Returns the service account that the credentials impersonate, if any. */
  Optional<String> getImpersonatedServiceAccount() {
    return impersonatedServiceAccount;
  }

  private Optional<String> getQuotaProjectId() {
    Credentials resolvedCredentials = getCredentials();
    return resolvedCredentials instanceof GoogleCredentials
        ? Optional.ofNullable(((GoogleCredentials) resolvedCredentials).getQuotaProjectId())
        : Optional.empty();
  }

  public String getUniverseDomain() {
    String universeDomain = Credentials.GOOGLE_DEFAULT_UNIVERSE;
    try {
      universeDomain = getCredentials().getUniverseDomain();
    } catch (IOException e) {
      log.warn(
          "Caught Exception while querying the Universe Domain, continuing with GOOGLE_DEFAULT_UNIVERSE");
    }
    return universeDomain;
  }
}
