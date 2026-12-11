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

import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.api.gax.rpc.HeaderProvider;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.util.Calendar;
import java.util.Date;
import java.util.Optional;
import java.util.function.Consumer;
import org.junit.BeforeClass;
import org.junit.Test;

public class ClientCacheKeyTest {

  private static final String UNIVERSE_DOMAIN = "googleapis.com";
  private static final HeaderProvider HEADERS =
      FixedHeaderProvider.create("user-agent", "test-agent");
  private static final String SERVICE_ACCOUNT = "sa@project.iam.gserviceaccount.com";

  private static PrivateKey privateKey;

  @BeforeClass
  public static void createPrivateKey() throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    privateKey = generator.generateKeyPair().getPrivate();
  }

  @Test
  public void testSameCredentialsAndSettingsHaveEqualKeys() {
    ClientCacheKey key = key(serviceAccount("client@project.iam.gserviceaccount.com"), config());
    ClientCacheKey sameKey =
        key(serviceAccount("client@project.iam.gserviceaccount.com"), config());

    assertThat(sameKey).isEqualTo(key);
    assertThat(sameKey.hashCode()).isEqualTo(key.hashCode());
    assertThat(key(serviceAccount("other@project.iam.gserviceaccount.com"), config()))
        .isNotEqualTo(key);
  }

  @Test
  public void testRefreshingTheAccessTokenKeepsTheKey() {
    ServiceAccountCredentials.Builder refreshed = serviceAccountBuilder(SERVICE_ACCOUNT);
    refreshed.setAccessToken(
        new AccessToken("refreshed-token", new Date(System.currentTimeMillis() + 3_600_000)));

    assertThat(key(refreshed.build(), config()))
        .isEqualTo(key(serviceAccount(SERVICE_ACCOUNT), config()));
    assertThat(
            key(
                impersonated(refreshed.build(), "target@project.iam.gserviceaccount.com"),
                config()))
        .isEqualTo(
            key(
                impersonated(
                    serviceAccount(SERVICE_ACCOUNT), "target@project.iam.gserviceaccount.com"),
                config()));
  }

  @Test
  public void testDistinctStaticAccessTokensHaveDistinctKeys() {
    GoogleCredentials tokenA = GoogleCredentials.create(new AccessToken("token-a", null));
    GoogleCredentials tokenB = GoogleCredentials.create(new AccessToken("token-b", null));
    // GoogleCredentials.equals() ignores the access token
    assertThat(tokenA).isEqualTo(tokenB);

    assertThat(key(tokenA, config())).isNotEqualTo(key(tokenB, config()));
    assertThat(key(impersonated(tokenA, SERVICE_ACCOUNT), config()))
        .isNotEqualTo(key(impersonated(tokenB, SERVICE_ACCOUNT), config()));
    assertThat(key(GoogleCredentials.create(new AccessToken("token-a", null)), config()))
        .isEqualTo(key(tokenA, config()));
  }

  @Test
  public void testAccessTokenProvidersWithDistinctStateHaveDistinctKeys() {
    Credentials alice = new AccessTokenProviderCredentials(new TestAccessTokenProvider("alice"));
    Credentials bob = new AccessTokenProviderCredentials(new TestAccessTokenProvider("bob"));
    // AccessTokenProviderCredentials inherits GoogleCredentials.equals()
    assertThat(alice).isEqualTo(bob);

    assertThat(key(alice, config())).isNotEqualTo(key(bob, config()));
    assertThat(
            key(new AccessTokenProviderCredentials(new TestAccessTokenProvider("alice")), config()))
        .isEqualTo(key(alice, config()));
  }

  @Test
  public void testFileCredentialsAccessTokenProviderInPlaceReplacementChangesKey()
      throws IOException {
    Path file = Files.createTempFile("bq-creds-", ".json");
    try {
      Files.write(file, "first-credentials".getBytes(UTF_8));
      BigQueryConfig fileConfig =
          config(
              c -> {
                when(c.getAccessTokenProviderFQCN())
                    .thenReturn(Optional.of(FileCredentialsAccessTokenProvider.class.getName()));
                when(c.getAccessTokenProviderConfig()).thenReturn(Optional.of(file.toString()));
              });
      Credentials creds =
          new AccessTokenProviderCredentials(
              new FileCredentialsAccessTokenProvider(file.toString()));

      ClientCacheKey initial = key(creds, fileConfig);
      assertThat(key(creds, fileConfig)).isEqualTo(initial);

      Files.write(file, "second-principal-credentials".getBytes(UTF_8));
      Files.setLastModifiedTime(
          file, FileTime.fromMillis(Files.getLastModifiedTime(file).toMillis() + 2_000));
      assertThat(key(creds, fileConfig)).isNotEqualTo(initial);

      Files.delete(file);
      assertThat(key(creds, fileConfig)).isEqualTo(key(creds, fileConfig));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void testNestedExternalAccountCredentialsHaveDistinctKeys() throws IOException {
    Credentials poolA =
        impersonated(externalAccount("//iam.googleapis.com/pools/pool-a"), SERVICE_ACCOUNT);
    Credentials poolB =
        impersonated(externalAccount("//iam.googleapis.com/pools/pool-b"), SERVICE_ACCOUNT);
    // ExternalAccountCredentials inherits GoogleCredentials.equals()
    assertThat(poolA).isEqualTo(poolB);

    assertThat(key(poolA, config())).isNotEqualTo(key(poolB, config()));
    assertThat(
            key(
                impersonated(externalAccount("//iam.googleapis.com/pools/pool-a"), SERVICE_ACCOUNT),
                config()))
        .isEqualTo(key(poolA, config()));
  }

  @Test
  public void testDistinctImpersonatedServiceAccountsHaveDistinctKeys() {
    ServiceAccountCredentials source = serviceAccount(SERVICE_ACCOUNT);

    assertThat(key(impersonated(source, "a@project.iam.gserviceaccount.com"), config()))
        .isNotEqualTo(key(impersonated(source, "b@project.iam.gserviceaccount.com"), config()));
  }

  @Test
  public void testKeyDoesNotDependOnHowEqualStringsAreShared() {
    ImpersonatedCredentials credentials =
        impersonated(GoogleCredentials.create(new AccessToken("token", null)), SERVICE_ACCOUNT);
    // Rebuilding deserialized credentials, as BigQueryClientFactory does, replaces some strings
    // that the original credentials shared with equal but distinct instances
    ImpersonatedCredentials rebuilt =
        ((ImpersonatedCredentials)
                BigQueryUtil.getCredentialsFromByteArray(
                    BigQueryUtil.getCredentialsByteArray(credentials)))
            .createWithCustomCalendar(Calendar.getInstance());

    assertThat(key(rebuilt, config())).isEqualTo(key(credentials, config()));
  }

  @Test
  public void testUserIsPartOfTheKeyOfCustomAccessTokenProviders() {
    Credentials credentials =
        new AccessTokenProviderCredentials(new TestAccessTokenProvider("shared"));
    Consumer<BigQueryConfig> customProvider =
        config ->
            when(config.getAccessTokenProviderFQCN())
                .thenReturn(Optional.of(TestAccessTokenProvider.class.getName()));

    ClientCacheKey alice =
        key(credentials, user(customProvider, "alice", ImmutableSet.of("analysts", "admins")));

    assertThat(key(credentials, user(customProvider, "bob", ImmutableSet.of("analysts", "admins"))))
        .isNotEqualTo(alice);
    assertThat(key(credentials, user(customProvider, "alice", ImmutableSet.of("analysts"))))
        .isNotEqualTo(alice);
    assertThat(
            key(credentials, user(customProvider, "alice", ImmutableSet.of("admins", "analysts"))))
        .isEqualTo(alice);
  }

  @Test
  public void testUserIsNotPartOfTheKeyOfOtherCredentials() {
    Consumer<BigQueryConfig> fileProvider =
        config ->
            when(config.getAccessTokenProviderConfig())
                .thenReturn(Optional.of("/etc/credentials.json"));
    Consumer<BigQueryConfig> applicationDefault = config -> {};

    assertThat(key(null, user(fileProvider, "alice", ImmutableSet.of("analysts"))))
        .isEqualTo(key(null, user(fileProvider, "bob", ImmutableSet.of("admins"))));
    assertThat(key(null, user(applicationDefault, "alice", ImmutableSet.of("analysts"))))
        .isEqualTo(key(null, user(applicationDefault, "bob", ImmutableSet.of("admins"))));
  }

  @Test
  public void testCredentialsOptionsArePartOfTheKey() {
    ClientCacheKey key = key(null, config());

    assertDistinct(key, config -> when(config.getAccessToken()).thenReturn(Optional.of("token")));
    assertDistinct(
        key, config -> when(config.getCredentialsKey()).thenReturn(Optional.of("base64-key")));
    assertDistinct(
        key,
        config -> when(config.getCredentialsFile()).thenReturn(Optional.of("/etc/credentials")));
    assertDistinct(
        key,
        config ->
            when(config.getAccessTokenProviderFQCN())
                .thenReturn(Optional.of(TestAccessTokenProvider.class.getName())));
    assertDistinct(
        key,
        config ->
            when(config.getAccessTokenProviderConfig()).thenReturn(Optional.of("provider-config")));
    assertDistinct(
        key,
        config -> when(config.getCredentialsScopes()).thenReturn(Optional.of(ImmutableList.of())));
    assertThat(key(null, config(), "other-universe.com")).isNotEqualTo(key);
  }

  @Test
  public void testCredentialsScopesAreComparedAsASet() {
    ClientCacheKey key =
        key(
            null,
            config(
                config ->
                    when(config.getCredentialsScopes())
                        .thenReturn(Optional.of(ImmutableList.of("scope-a", "scope-b")))));

    assertThat(
            key(
                null,
                config(
                    config ->
                        when(config.getCredentialsScopes())
                            .thenReturn(Optional.of(ImmutableList.of("scope-b", "scope-a"))))))
        .isEqualTo(key);
    assertDistinct(
        key,
        config ->
            when(config.getCredentialsScopes())
                .thenReturn(Optional.of(ImmutableList.of("scope-a"))));
  }

  @Test
  public void testClientSettingsArePartOfTheKey() {
    ClientCacheKey key = key(null, config());

    assertDistinct(
        key,
        config ->
            when(config.getBigQueryStorageGrpcEndpoint()).thenReturn(Optional.of("localhost:1")));
    assertDistinct(
        key,
        config ->
            when(config.getBigQueryHttpEndpoint()).thenReturn(Optional.of("http://localhost:2")));
    assertDistinct(
        key, config -> when(config.getFlowControlWindowBytes()).thenReturn(Optional.of(1 << 20)));
    assertDistinct(
        key,
        config -> when(config.getCreateReadSessionTimeoutInSeconds()).thenReturn(Optional.of(10L)));
    assertDistinct(key, config -> when(config.getParentProjectId()).thenReturn("project"));
    assertDistinct(
        key, config -> when(config.useParentProjectForMetadataOperations()).thenReturn(true));
    assertDistinct(
        key,
        config ->
            when(config.getBigQueryProxyConfig())
                .thenReturn(proxy(Optional.of("http://proxy:3128"), Optional.empty())));
    assertDistinct(
        key,
        config ->
            when(config.getBigQueryProxyConfig())
                .thenReturn(proxy(Optional.empty(), Optional.of("password"))));
    assertThat(
            ClientCacheKey.create(
                null,
                UNIVERSE_DOMAIN,
                FixedHeaderProvider.create("user-agent", "other-agent"),
                config()))
        .isNotEqualTo(key);
  }

  @Test
  public void testChannelPoolSizeIsNotPartOfTheKey() {
    assertThat(key(null, config(config -> when(config.getChannelPoolSize()).thenReturn(4))))
        .isEqualTo(key(null, config(config -> when(config.getChannelPoolSize()).thenReturn(1))));
  }

  @Test
  public void testKeyRetainsNoSecret() {
    ImmutableList<String> secrets =
        ImmutableList.of(
            "secret-access-token",
            "secret-credentials-key",
            "secret-provider-config",
            "secret-proxy-password",
            "secret-static-token");
    BigQueryConfig config =
        config(
            c -> {
              when(c.getAccessToken()).thenReturn(Optional.of("secret-access-token"));
              when(c.getCredentialsKey()).thenReturn(Optional.of("secret-credentials-key"));
              when(c.getAccessTokenProviderConfig())
                  .thenReturn(Optional.of("secret-provider-config"));
              when(c.getBigQueryProxyConfig())
                  .thenReturn(
                      proxy(
                          Optional.of("http://proxy:3128"), Optional.of("secret-proxy-password")));
            });
    Credentials credentials =
        impersonated(
            GoogleCredentials.create(new AccessToken("secret-static-token", null)),
            SERVICE_ACCOUNT);

    ClientCacheKey key = key(credentials, config);

    for (Object component : key.getComponents()) {
      for (String secret : secrets) {
        assertThat(String.valueOf(component)).doesNotContain(secret);
      }
    }
    for (String secret : secrets) {
      assertThat(key.toString()).doesNotContain(secret);
    }
    String credentialsDigest = (String) key.getComponents().get(0);
    assertThat(key.toString()).doesNotContain(credentialsDigest);
    assertThat(Serializable.class.isAssignableFrom(ClientCacheKey.class)).isFalse();
  }

  @Test
  public void testMissingCredentialsHeadersAndProxyConfig() {
    BigQueryConfig config = mock(BigQueryConfig.class);

    ClientCacheKey key = ClientCacheKey.create(null, null, null, config);

    assertThat(ClientCacheKey.create(null, null, null, mock(BigQueryConfig.class))).isEqualTo(key);
  }

  private static ClientCacheKey key(Credentials credentials, BigQueryConfig config) {
    return key(credentials, config, UNIVERSE_DOMAIN);
  }

  private static ClientCacheKey key(
      Credentials credentials, BigQueryConfig config, String universeDomain) {
    return ClientCacheKey.create(credentials, universeDomain, HEADERS, config);
  }

  private static void assertDistinct(ClientCacheKey key, Consumer<BigQueryConfig> change) {
    assertThat(key(null, config(change))).isNotEqualTo(key);
  }

  private static BigQueryConfig config() {
    return config(config -> {});
  }

  private static BigQueryConfig config(Consumer<BigQueryConfig> customization) {
    BigQueryConfig config = mock(BigQueryConfig.class);
    when(config.getBigQueryProxyConfig()).thenReturn(proxy(Optional.empty(), Optional.empty()));
    customization.accept(config);
    return config;
  }

  private static BigQueryConfig user(
      Consumer<BigQueryConfig> customization, String userName, ImmutableSet<String> groups) {
    return config(
        config -> {
          customization.accept(config);
          when(config.getLoggedInUserName()).thenReturn(userName);
          when(config.getLoggedInUserGroups()).thenReturn(groups);
        });
  }

  private static BigQueryProxyConfig proxy(Optional<String> uri, Optional<String> password) {
    return new BigQueryProxyConfig() {
      @Override
      public Optional<URI> getProxyUri() {
        return uri.map(URI::create);
      }

      @Override
      public Optional<String> getProxyUsername() {
        return password.map(unused -> "proxy-user");
      }

      @Override
      public Optional<String> getProxyPassword() {
        return password;
      }
    };
  }

  private static ServiceAccountCredentials serviceAccount(String clientEmail) {
    return serviceAccountBuilder(clientEmail).build();
  }

  private static ServiceAccountCredentials.Builder serviceAccountBuilder(String clientEmail) {
    return ServiceAccountCredentials.newBuilder()
        .setClientId("client-id")
        .setClientEmail(clientEmail)
        .setPrivateKey(privateKey)
        .setPrivateKeyId("private-key-id")
        .setProjectId("project");
  }

  static ImpersonatedCredentials impersonated(GoogleCredentials source, String target) {
    return ImpersonatedCredentials.newBuilder()
        .setSourceCredentials(source)
        .setTargetPrincipal(target)
        .setScopes(ImmutableList.of(BigQueryCredentialsSupplier.CLOUD_PLATFORM_SCOPE))
        .build();
  }

  static GoogleCredentials externalAccount(String audience) throws IOException {
    String json =
        "{\"type\": \"external_account\","
            + " \"audience\": \""
            + audience
            + "\","
            + " \"subject_token_type\": \"urn:ietf:params:oauth:token-type:jwt\","
            + " \"token_url\": \"https://sts.googleapis.com/v1/token\","
            + " \"credential_source\": {\"file\": \"/var/run/token\"}}";
    return GoogleCredentials.fromStream(new ByteArrayInputStream(json.getBytes(UTF_8)));
  }

  /** A provider whose principal depends on its state, like one resolving the current user. */
  static final class TestAccessTokenProvider implements AccessTokenProvider {
    private static final long serialVersionUID = 1L;

    private final String principal;

    TestAccessTokenProvider(String principal) {
      this.principal = principal;
    }

    @Override
    public AccessToken getAccessToken() {
      return new AccessToken("token-of-" + principal, null);
    }
  }
}
