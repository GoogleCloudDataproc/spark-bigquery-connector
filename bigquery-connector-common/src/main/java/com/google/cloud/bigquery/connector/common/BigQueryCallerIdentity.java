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

import static com.google.common.base.Preconditions.checkNotNull;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.google.common.collect.ImmutableSet;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.SecureRandom;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Identifies the Google Cloud principal that the connector authenticates as, without retaining any
 * secret. It scopes the JVM-wide caches, so that a materialized query result, a read session or a
 * table created for one caller is never served to a caller with different credentials.
 *
 * <p>The identity follows the precedence of {@link BigQueryCredentialsSupplier}: access token
 * provider, access token, credentials key, credentials file, then application default credentials,
 * plus the service account to impersonate and the credentials scopes. Access tokens and credentials
 * keys are represented by an HMAC-SHA256 digest computed with a random key that is generated once
 * per JVM and never leaves it. Credentials files (including the one read by {@link
 * FileCredentialsAccessTokenProvider}) are represented by a digest of their canonical path and file
 * attributes, so that replacing a file results in a new identity.
 *
 * <p>The principal of any other {@link AccessTokenProvider} may depend on state the connector
 * cannot see, such as the current user. {@link #fromConfig} returns {@link Optional#empty()} in
 * that case, and callers must then bypass the shared caches.
 *
 * <p>Instances are only meaningful within the JVM that created them, and are therefore not
 * serializable.
 */
public final class BigQueryCallerIdentity {

  enum AuthSource {
    ACCESS_TOKEN_PROVIDER_FILE,
    ACCESS_TOKEN,
    CREDENTIALS_KEY,
    CREDENTIALS_FILE,
    APPLICATION_DEFAULT
  }

  private static final String APPLICATION_DEFAULT_FINGERPRINT = "application-default";
  private static final int FINGERPRINT_PREFIX_LENGTH = 8;
  private static final SecureRandom SECURE_RANDOM = new SecureRandom();
  private static final HashFunction HMAC_SHA256 = Hashing.hmacSha256(newRandomKey());

  private final AuthSource authSource;
  private final String sourceFingerprint;
  private final Optional<String> impersonatedServiceAccount;
  private final Optional<ImmutableSet<String>> credentialsScopes;
  private final Optional<String> universeDomain;
  private final Optional<String> quotaProjectId;

  private BigQueryCallerIdentity(
      AuthSource authSource,
      String sourceFingerprint,
      Optional<String> impersonatedServiceAccount,
      Optional<ImmutableSet<String>> credentialsScopes,
      Optional<String> universeDomain,
      Optional<String> quotaProjectId) {
    this.authSource = checkNotNull(authSource, "authSource");
    this.sourceFingerprint = checkNotNull(sourceFingerprint, "sourceFingerprint");
    this.impersonatedServiceAccount =
        checkNotNull(impersonatedServiceAccount, "impersonatedServiceAccount");
    this.credentialsScopes = checkNotNull(credentialsScopes, "credentialsScopes");
    this.universeDomain = checkNotNull(universeDomain, "universeDomain");
    this.quotaProjectId = checkNotNull(quotaProjectId, "quotaProjectId");
  }

  /**
   * Returns the identity of the principal that {@code config} authenticates as, or {@link
   * Optional#empty()} if it cannot be determined, in which case shared caches must not be used.
   *
   * <p>This method does not create credentials: it neither reads the content of credentials files
   * nor contacts any server.
   *
   * @param config the connector configuration
   * @param universeDomain the universe domain of the credentials, if already resolved
   * @param quotaProjectId the quota project of the credentials, if already resolved
   */
  public static Optional<BigQueryCallerIdentity> fromConfig(
      BigQueryConfig config, Optional<String> universeDomain, Optional<String> quotaProjectId) {
    checkNotNull(config, "config");
    return create(
        config.getAccessTokenProviderFQCN(),
        config.getAccessTokenProviderConfig(),
        config.getAccessToken(),
        config.getCredentialsKey(),
        config.getCredentialsFile(),
        BigQueryCredentialsSupplier.resolveServiceAccountToImpersonate(
            config.getLoggedInUserName(),
            config.getLoggedInUserGroups(),
            config.getImpersonationServiceAccountsForUsers(),
            config.getImpersonationServiceAccountsForGroups(),
            config.getImpersonationServiceAccount()),
        config.getCredentialsScopes(),
        universeDomain,
        quotaProjectId);
  }

  static Optional<BigQueryCallerIdentity> create(
      Optional<String> accessTokenProviderFQCN,
      Optional<String> accessTokenProviderConfig,
      Optional<String> accessToken,
      Optional<String> credentialsKey,
      Optional<String> credentialsFile,
      Optional<String> impersonatedServiceAccount,
      Optional<? extends Collection<String>> credentialsScopes,
      Optional<String> universeDomain,
      Optional<String> quotaProjectId) {
    Optional<String> effectiveAccessTokenProviderFQCN =
        BigQueryCredentialsSupplier.resolveEffectiveAccessTokenProviderFQCN(
            accessTokenProviderFQCN, accessTokenProviderConfig);
    final AuthSource authSource;
    final Optional<String> sourceFingerprint;
    if (effectiveAccessTokenProviderFQCN.isPresent()) {
      if (!FileCredentialsAccessTokenProvider.class
              .getName()
              .equals(effectiveAccessTokenProviderFQCN.get())
          || !accessTokenProviderConfig.isPresent()) {
        // The principal of an arbitrary provider is opaque to the connector.
        return Optional.empty();
      }
      authSource = AuthSource.ACCESS_TOKEN_PROVIDER_FILE;
      sourceFingerprint = fileFingerprint(accessTokenProviderConfig.get());
    } else if (accessToken.isPresent()) {
      authSource = AuthSource.ACCESS_TOKEN;
      sourceFingerprint = Optional.of(hmacSha256Hex(accessToken.get()));
    } else if (credentialsKey.isPresent()) {
      authSource = AuthSource.CREDENTIALS_KEY;
      sourceFingerprint = Optional.of(hmacSha256Hex(credentialsKey.get()));
    } else if (credentialsFile.isPresent()) {
      authSource = AuthSource.CREDENTIALS_FILE;
      sourceFingerprint = fileFingerprint(credentialsFile.get());
    } else {
      authSource = AuthSource.APPLICATION_DEFAULT;
      sourceFingerprint = Optional.of(APPLICATION_DEFAULT_FINGERPRINT);
    }
    Optional<ImmutableSet<String>> normalizedScopes = credentialsScopes.map(ImmutableSet::copyOf);
    return sourceFingerprint.map(
        fingerprint ->
            new BigQueryCallerIdentity(
                authSource,
                fingerprint,
                impersonatedServiceAccount,
                normalizedScopes,
                universeDomain,
                quotaProjectId));
  }

  /** Returns a copy of this identity with the given universe domain and quota project. */
  BigQueryCallerIdentity withCredentialsMetadata(
      Optional<String> universeDomain, Optional<String> quotaProjectId) {
    return new BigQueryCallerIdentity(
        authSource,
        sourceFingerprint,
        impersonatedServiceAccount,
        credentialsScopes,
        universeDomain,
        quotaProjectId);
  }

  /**
   * Returns the hex encoded HMAC-SHA256 of {@code value}, keyed with a random key that is generated
   * once per JVM and never serialized. The result can only be compared with other results computed
   * in the same JVM.
   */
  static String hmacSha256Hex(String value) {
    return HMAC_SHA256.hashString(checkNotNull(value, "value"), UTF_8).toString();
  }

  /**
   * Returns the hex encoded HMAC-SHA256 of {@code value}, keyed with the same per-JVM random key as
   * {@link #hmacSha256Hex(String)}.
   */
  static String hmacSha256Hex(byte[] value) {
    return HMAC_SHA256.hashBytes(checkNotNull(value, "value")).toString();
  }

  /**
   * Fingerprints the file that {@code file} points to, by its canonical path and attributes.
   * Returns empty if the file is not a readable regular file.
   */
  static Optional<String> fileFingerprint(String file) {
    try {
      Path realPath = Paths.get(file).toRealPath();
      BasicFileAttributes attributes = Files.readAttributes(realPath, BasicFileAttributes.class);
      if (!attributes.isRegularFile()) {
        return Optional.empty();
      }
      Hasher hasher = HMAC_SHA256.newHasher();
      putString(hasher, realPath.toString());
      putString(hasher, String.valueOf(attributes.fileKey()));
      hasher.putLong(attributes.size());
      hasher.putLong(attributes.lastModifiedTime().to(TimeUnit.NANOSECONDS));
      return Optional.of(hasher.hash().toString());
    } catch (IOException | InvalidPathException | SecurityException e) {
      return Optional.empty();
    }
  }

  private static void putString(Hasher hasher, String value) {
    byte[] bytes = value.getBytes(UTF_8);
    hasher.putInt(bytes.length).putBytes(bytes);
  }

  private static byte[] newRandomKey() {
    byte[] key = new byte[32];
    SECURE_RANDOM.nextBytes(key);
    return key;
  }

  AuthSource getAuthSource() {
    return authSource;
  }

  Optional<String> getImpersonatedServiceAccount() {
    return impersonatedServiceAccount;
  }

  Optional<ImmutableSet<String>> getCredentialsScopes() {
    return credentialsScopes;
  }

  Optional<String> getUniverseDomain() {
    return universeDomain;
  }

  Optional<String> getQuotaProjectId() {
    return quotaProjectId;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof BigQueryCallerIdentity)) {
      return false;
    }
    BigQueryCallerIdentity that = (BigQueryCallerIdentity) o;
    return authSource == that.authSource
        && sourceFingerprint.equals(that.sourceFingerprint)
        && impersonatedServiceAccount.equals(that.impersonatedServiceAccount)
        && credentialsScopes.equals(that.credentialsScopes)
        && universeDomain.equals(that.universeDomain)
        && quotaProjectId.equals(that.quotaProjectId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        authSource,
        sourceFingerprint,
        impersonatedServiceAccount,
        credentialsScopes,
        universeDomain,
        quotaProjectId);
  }

  /** Describes the identity without revealing the fingerprint or the impersonated account. */
  @Override
  public String toString() {
    String fingerprint =
        authSource == AuthSource.APPLICATION_DEFAULT
            ? sourceFingerprint
            : sourceFingerprint.substring(0, FINGERPRINT_PREFIX_LENGTH) + "...";
    return "BigQueryCallerIdentity{authSource="
        + authSource
        + ", fingerprint="
        + fingerprint
        + ", impersonation="
        + (impersonatedServiceAccount.isPresent() ? "<set>" : "<none>")
        + ", credentialsScopes="
        + credentialsScopes.map(scopes -> scopes.size() + " scope(s)").orElse("<default>")
        + ", universeDomain="
        + universeDomain.orElse("<unresolved>")
        + ", quotaProjectId="
        + (quotaProjectId.isPresent() ? "<set>" : "<none>")
        + "}";
  }
}
