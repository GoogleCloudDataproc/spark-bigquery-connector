/*
 * Copyright 2026 Google LLC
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
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSortedSet;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Identifies the gRPC clients that {@link BigQueryClientFactory} instances can share: two factories
 * use the same cached client only if their keys are equal.
 *
 * <p>The key covers the credentials that the client authenticates with and the settings used to
 * create it. Secrets (credentials material, access tokens, the access token provider configuration
 * and the proxy password) are only kept as HMAC-SHA256 digests computed with the random per-JVM key
 * of {@link BigQueryCallerIdentity#hmacSha256Hex(String)}. A key is therefore only meaningful in
 * the JVM that created it, and it is not serializable.
 *
 * <p>The credentials are compared by a digest of their Java serialization, without the access token
 * they may have cached. Unlike {@code GoogleCredentials.equals()}, which only compares the quota
 * project and the universe domain, this tells apart static access tokens, the sources of {@link
 * ImpersonatedCredentials} (including external account credentials) and the state of the provider
 * of {@link AccessTokenProviderCredentials}, while credentials that merely refreshed their access
 * token keep sharing a client.
 *
 * <p>The principal of an {@link AccessTokenProvider} other than {@link
 * FileCredentialsAccessTokenProvider} may also depend on the user it runs for, so in that case the
 * key also includes the logged in user name and groups.
 *
 * <p>The channel pool size is deliberately not part of the key: a factory that requests a different
 * pool size shares the cached client, together with the {@link ReadRowsChannelSelector} matching
 * that client's pool.
 */
final class ClientCacheKey {

  private static final String NONE = "<none>";
  private static final int DIGEST_PREFIX_LENGTH = 8;

  private final ImmutableList<Object> components;
  private final int hashCode;
  private final String description;

  private ClientCacheKey(ImmutableList<Object> components, String description) {
    this.components = components;
    this.hashCode = components.hashCode();
    this.description = description;
  }

  /**
   * Creates the key of the clients built from the given credentials, universe domain, headers and
   * configuration.
   *
   * @param credentials the credentials that the clients authenticate with
   * @param universeDomain the universe domain of the credentials
   * @param headerProvider the provider of the headers sent by the clients
   * @param config the configuration that the clients are created from
   */
  static ClientCacheKey create(
      @Nullable Credentials credentials,
      @Nullable String universeDomain,
      @Nullable HeaderProvider headerProvider,
      BigQueryConfig config) {
    Optional<String> accessTokenProviderFQCN =
        BigQueryCredentialsSupplier.resolveEffectiveAccessTokenProviderFQCN(
            config.getAccessTokenProviderFQCN(), config.getAccessTokenProviderConfig());
    boolean isFileCredentialsProvider =
        accessTokenProviderFQCN.isPresent()
            && FileCredentialsAccessTokenProvider.class
                .getName()
                .equals(accessTokenProviderFQCN.get());
    boolean userDependentPrincipal =
        accessTokenProviderFQCN.isPresent() && !isFileCredentialsProvider;
    Optional<String> accessTokenProviderFileFingerprint =
        isFileCredentialsProvider
            ? config.getAccessTokenProviderConfig().flatMap(BigQueryCallerIdentity::fileFingerprint)
            : Optional.empty();
    BigQueryProxyConfig proxyConfig = config.getBigQueryProxyConfig();
    String credentialsDigest = credentialsDigest(credentials);
    ImmutableList<Object> components =
        ImmutableList.of(
            // The credentials
            credentialsDigest,
            nonRefreshableAccessTokenDigest(credentials),
            accessTokenProviderFQCN,
            config.getAccessTokenProviderConfig().map(BigQueryCallerIdentity::hmacSha256Hex),
            accessTokenProviderFileFingerprint,
            config.getAccessToken().map(BigQueryCallerIdentity::hmacSha256Hex),
            config.getCredentialsKey().map(BigQueryCallerIdentity::hmacSha256Hex),
            config.getCredentialsFile(),
            config.getCredentialsScopes().map(ImmutableSet::copyOf),
            userDependentPrincipal
                ? Optional.ofNullable(config.getLoggedInUserName())
                : Optional.empty(),
            userDependentPrincipal
                ? sortedGroups(config.getLoggedInUserGroups())
                : ImmutableSortedSet.of(),
            Optional.ofNullable(universeDomain),
            // The settings the clients are created with
            headers(headerProvider),
            config.getBigQueryStorageGrpcEndpoint(),
            config.getBigQueryHttpEndpoint(),
            config.getFlowControlWindowBytes(),
            config.getCreateReadSessionTimeoutInSeconds(),
            proxyConfig == null ? Optional.<URI>empty() : proxyConfig.getProxyUri(),
            proxyConfig == null ? Optional.<String>empty() : proxyConfig.getProxyUsername(),
            proxyConfig == null
                ? Optional.<String>empty()
                : proxyConfig.getProxyPassword().map(BigQueryCallerIdentity::hmacSha256Hex),
            Optional.ofNullable(config.getParentProjectId()),
            config.useParentProjectForMetadataOperations());
    String description =
        "ClientCacheKey{credentials="
            + abbreviate(credentialsDigest)
            + ", accessTokenProvider="
            + accessTokenProviderFQCN.orElse(NONE)
            + ", bigQueryStorageGrpcEndpoint="
            + config.getBigQueryStorageGrpcEndpoint().orElse("<default>")
            + "}";
    return new ClientCacheKey(components, description);
  }

  /**
   * Returns a digest of the serialized credentials, excluding the access token that they cached, so
   * that refreshing the token does not change the digest.
   */
  private static String credentialsDigest(@Nullable Credentials credentials) {
    if (credentials == null) {
      return NONE;
    }
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new CachedAccessTokenExcludingOutputStream(bytes)) {
      out.writeObject(credentials);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to serialize the credentials", e);
    }
    return BigQueryCallerIdentity.hmacSha256Hex(bytes.toByteArray());
  }

  /**
   * Returns a digest of the access token of credentials that cannot refresh it, such as the ones
   * created by {@code GoogleCredentials.create(AccessToken)}, either directly or as the source of
   * {@link ImpersonatedCredentials}. Their access token is all that identifies them, and is
   * excluded from {@link #credentialsDigest(Credentials)}.
   */
  private static Optional<String> nonRefreshableAccessTokenDigest(
      @Nullable Credentials credentials) {
    if (credentials instanceof ImpersonatedCredentials) {
      return nonRefreshableAccessTokenDigest(
          ((ImpersonatedCredentials) credentials).getSourceCredentials());
    }
    if (credentials == null
        || (credentials.getClass() != GoogleCredentials.class
            && credentials.getClass() != OAuth2Credentials.class)) {
      return Optional.empty();
    }
    return Optional.ofNullable(((OAuth2Credentials) credentials).getAccessToken())
        .map(token -> token.getTokenValue())
        .map(BigQueryCallerIdentity::hmacSha256Hex);
  }

  private static ImmutableSortedSet<String> sortedGroups(@Nullable Collection<String> groups) {
    if (groups == null) {
      return ImmutableSortedSet.of();
    }
    ImmutableSortedSet.Builder<String> sorted = ImmutableSortedSet.naturalOrder();
    groups.stream().filter(Objects::nonNull).forEach(sorted::add);
    return sorted.build();
  }

  private static Map<String, String> headers(@Nullable HeaderProvider headerProvider) {
    Map<String, String> headers = headerProvider == null ? null : headerProvider.getHeaders();
    return headers == null
        ? ImmutableMap.of()
        : Collections.unmodifiableMap(new HashMap<>(headers));
  }

  @VisibleForTesting
  ImmutableList<Object> getComponents() {
    return components;
  }

  private static String abbreviate(String digest) {
    return digest.length() > DIGEST_PREFIX_LENGTH
        ? digest.substring(0, DIGEST_PREFIX_LENGTH) + "..."
        : digest;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ClientCacheKey)) {
      return false;
    }
    ClientCacheKey that = (ClientCacheKey) o;
    return hashCode == that.hashCode && components.equals(that.components);
  }

  @Override
  public int hashCode() {
    return hashCode;
  }

  /** Describes the key without revealing any secret or complete digest. */
  @Override
  public String toString() {
    return description;
  }

  /**
   * Serializes credentials without the access token and request metadata that they cached, which
   * change whenever the credentials refresh their token. Equal strings are also written once, so
   * that the output does not depend on whether equal strings are the same instance.
   */
  private static final class CachedAccessTokenExcludingOutputStream extends ObjectOutputStream {

    // OAuth2Credentials keeps its cached access token and matching request metadata in a private
    // nested OAuthValue class. Deriving the binary name from OAuth2Credentials.class stays valid
    // when the library is relocated in a shaded jar.
    @Nullable private static final Class<?> OAUTH_VALUE_CLASS = findOAuthValueClass();

    private final Map<String, String> canonicalStrings = new HashMap<>();

    @Nullable
    private static Class<?> findOAuthValueClass() {
      try {
        return Class.forName(
            OAuth2Credentials.class.getName() + "$OAuthValue",
            false,
            OAuth2Credentials.class.getClassLoader());
      } catch (ClassNotFoundException | LinkageError | SecurityException e) {
        return null;
      }
    }

    CachedAccessTokenExcludingOutputStream(OutputStream out) throws IOException {
      super(out);
      try {
        enableReplaceObject(true);
      } catch (SecurityException e) {
        // The cached token is then part of the digest: credentials that refreshed their token at
        // different times do not share a client, but distinct credentials still never do.
      }
    }

    @Override
    protected Object replaceObject(Object object) {
      if (object instanceof String) {
        return canonicalStrings.computeIfAbsent((String) object, string -> string);
      }
      if (object.getClass() == OAUTH_VALUE_CLASS) {
        return null;
      }
      return object;
    }
  }
}
