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
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.connector.common.BigQueryCallerIdentity.AuthSource;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.Optional;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class BigQueryCallerIdentityTest {

  private static final String TOKEN_A = "test-access-token-a";
  private static final String TOKEN_B = "test-access-token-b";
  private static final String KEY_A = "eyJrZXkiOiAiYSJ9";
  private static final String KEY_B = "eyJrZXkiOiAiYiJ9";
  private static final String SA_A = "sa-a@project.iam.gserviceaccount.com";
  private static final String SA_B = "sa-b@project.iam.gserviceaccount.com";
  private static final String SA_GLOBAL = "sa-global@project.iam.gserviceaccount.com";

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private static BigQueryConfig config() {
    // Unstubbed Optional getters return Optional.empty(), and getLoggedInUserGroups() an empty set.
    return mock(BigQueryConfig.class);
  }

  private static Optional<BigQueryCallerIdentity> identity(BigQueryConfig config) {
    return BigQueryCallerIdentity.fromConfig(config, Optional.empty(), Optional.empty());
  }

  private static BigQueryConfig withAccessToken(String token) {
    BigQueryConfig config = config();
    when(config.getAccessToken()).thenReturn(Optional.of(token));
    return config;
  }

  private static BigQueryConfig withCredentialsKey(String key) {
    BigQueryConfig config = config();
    when(config.getCredentialsKey()).thenReturn(Optional.of(key));
    return config;
  }

  private static BigQueryConfig withCredentialsFile(String file) {
    BigQueryConfig config = config();
    when(config.getCredentialsFile()).thenReturn(Optional.of(file));
    return config;
  }

  private static BigQueryConfig withAccessTokenProvider(
      Optional<String> fqcn, Optional<String> providerConfig) {
    BigQueryConfig config = config();
    when(config.getAccessTokenProviderFQCN()).thenReturn(fqcn);
    when(config.getAccessTokenProviderConfig()).thenReturn(providerConfig);
    return config;
  }

  private File newFile(String name, String content) throws IOException {
    File file = temporaryFolder.newFile(name);
    Files.write(file.toPath(), content.getBytes(UTF_8));
    return file;
  }

  @Test
  public void testApplicationDefaultCredentials() {
    Optional<BigQueryCallerIdentity> identity = identity(config());

    assertThat(identity).isPresent();
    assertThat(identity.get().getAuthSource()).isEqualTo(AuthSource.APPLICATION_DEFAULT);
    assertThat(identity(config())).isEqualTo(identity);
  }

  @Test
  public void testAccessTokenIsHashed() {
    BigQueryCallerIdentity identity = identity(withAccessToken(TOKEN_A)).get();

    assertThat(identity.getAuthSource()).isEqualTo(AuthSource.ACCESS_TOKEN);
    assertThat(identity).isEqualTo(identity(withAccessToken(TOKEN_A)).get());
    assertThat(identity.hashCode()).isEqualTo(identity(withAccessToken(TOKEN_A)).get().hashCode());
    assertThat(identity).isNotEqualTo(identity(withAccessToken(TOKEN_B)).get());
    assertThat(identity).isNotEqualTo(identity(config()).get());
    assertThat(identity.toString()).doesNotContain(TOKEN_A);
    assertThat(identity.toString()).doesNotContain(BigQueryCallerIdentity.hmacSha256Hex(TOKEN_A));
  }

  @Test
  public void testCredentialsKeyIsHashed() {
    BigQueryCallerIdentity identity = identity(withCredentialsKey(KEY_A)).get();

    assertThat(identity.getAuthSource()).isEqualTo(AuthSource.CREDENTIALS_KEY);
    assertThat(identity).isEqualTo(identity(withCredentialsKey(KEY_A)).get());
    assertThat(identity).isNotEqualTo(identity(withCredentialsKey(KEY_B)).get());
    // The same string used as a token or as a key does not authenticate the same way.
    assertThat(identity).isNotEqualTo(identity(withAccessToken(KEY_A)).get());
    assertThat(identity.toString()).doesNotContain(KEY_A);
  }

  @Test
  public void testCredentialsFileIsIdentifiedByItsCanonicalPath() throws Exception {
    File file = newFile("credentials.json", "{\"type\": \"service_account\"}");
    File other = newFile("other.json", "{\"type\": \"service_account\"}");
    File subdirectory = temporaryFolder.newFolder("subdirectory");
    String nonCanonicalPath =
        new File(subdirectory, ".." + File.separator + file.getName()).getPath();

    BigQueryCallerIdentity identity = identity(withCredentialsFile(file.getPath())).get();

    assertThat(identity.getAuthSource()).isEqualTo(AuthSource.CREDENTIALS_FILE);
    assertThat(identity(withCredentialsFile(nonCanonicalPath)).get()).isEqualTo(identity);
    assertThat(identity(withCredentialsFile(other.getPath())).get()).isNotEqualTo(identity);
    assertThat(identity.toString()).doesNotContain(file.getPath());
  }

  @Test
  public void testCredentialsFileSymbolicLinkIsTheSameIdentity() throws Exception {
    File file = newFile("credentials.json", "{}");
    Path link = temporaryFolder.getRoot().toPath().resolve("link.json");
    try {
      Files.createSymbolicLink(link, file.toPath());
    } catch (IOException | UnsupportedOperationException e) {
      Assume.assumeNoException("Symbolic links are not supported", e);
    }

    assertThat(identity(withCredentialsFile(link.toString())))
        .isEqualTo(identity(withCredentialsFile(file.getPath())));
  }

  @Test
  public void testReplacedCredentialsFileIsANewIdentity() throws Exception {
    File file = newFile("credentials.json", "{\"client_email\": \"a@example.com\"}");
    BigQueryCallerIdentity before = identity(withCredentialsFile(file.getPath())).get();

    Files.write(file.toPath(), "{\"client_email\": \"other@example.com\"}".getBytes(UTF_8));
    Files.setLastModifiedTime(file.toPath(), FileTime.fromMillis(file.lastModified() + 10_000L));

    assertThat(identity(withCredentialsFile(file.getPath())).get()).isNotEqualTo(before);
  }

  @Test
  public void testUnusableCredentialsFileFailsClosed() throws Exception {
    File missing = new File(temporaryFolder.getRoot(), "missing.json");
    File directory = temporaryFolder.newFolder("directory");

    assertThat(identity(withCredentialsFile(missing.getPath()))).isEmpty();
    assertThat(identity(withCredentialsFile(directory.getPath()))).isEmpty();
    assertThat(identity(withCredentialsFile("invalid\u0000path"))).isEmpty();
  }

  @Test
  public void testFileCredentialsAccessTokenProvider() throws Exception {
    File file = newFile("credentials.json", "{}");
    String fileProvider = FileCredentialsAccessTokenProvider.class.getName();

    BigQueryCallerIdentity implied =
        identity(withAccessTokenProvider(Optional.empty(), Optional.of(file.getPath()))).get();
    BigQueryCallerIdentity explicit =
        identity(withAccessTokenProvider(Optional.of(fileProvider), Optional.of(file.getPath())))
            .get();

    assertThat(implied.getAuthSource()).isEqualTo(AuthSource.ACCESS_TOKEN_PROVIDER_FILE);
    assertThat(explicit).isEqualTo(implied);
    assertThat(implied).isNotEqualTo(identity(withCredentialsFile(file.getPath())).get());
    // Without a path the provider cannot authenticate, and a missing file cannot be identified.
    assertThat(identity(withAccessTokenProvider(Optional.of(fileProvider), Optional.empty())))
        .isEmpty();
    assertThat(
            identity(
                withAccessTokenProvider(
                    Optional.empty(),
                    Optional.of(new File(temporaryFolder.getRoot(), "missing").getPath()))))
        .isEmpty();
  }

  @Test
  public void testCustomAccessTokenProviderFailsClosed() {
    String custom = "com.example.CustomAccessTokenProvider";

    assertThat(identity(withAccessTokenProvider(Optional.of(custom), Optional.empty()))).isEmpty();
    assertThat(identity(withAccessTokenProvider(Optional.of(custom), Optional.of("config"))))
        .isEmpty();
    // A subclass of the file provider may authenticate differently.
    assertThat(
            identity(
                withAccessTokenProvider(
                    Optional.of(FileCredentialsAccessTokenProvider.class.getName() + "Subclass"),
                    Optional.of("config"))))
        .isEmpty();

    // The provider takes precedence over the other options, as in BigQueryCredentialsSupplier.
    BigQueryConfig config = withAccessTokenProvider(Optional.of(custom), Optional.empty());
    when(config.getAccessToken()).thenReturn(Optional.of(TOKEN_A));
    assertThat(identity(config)).isEmpty();
  }

  @Test
  public void testPrecedenceFollowsTheCredentialsSupplier() throws Exception {
    File file = newFile("credentials.json", "{}");

    BigQueryConfig tokenKeyAndFile = config();
    when(tokenKeyAndFile.getAccessToken()).thenReturn(Optional.of(TOKEN_A));
    when(tokenKeyAndFile.getCredentialsKey()).thenReturn(Optional.of(KEY_A));
    when(tokenKeyAndFile.getCredentialsFile()).thenReturn(Optional.of(file.getPath()));
    assertThat(identity(tokenKeyAndFile)).isEqualTo(identity(withAccessToken(TOKEN_A)));

    BigQueryConfig keyAndFile = config();
    when(keyAndFile.getCredentialsKey()).thenReturn(Optional.of(KEY_A));
    when(keyAndFile.getCredentialsFile()).thenReturn(Optional.of(file.getPath()));
    assertThat(identity(keyAndFile)).isEqualTo(identity(withCredentialsKey(KEY_A)));
  }

  @Test
  public void testImpersonationIsPartOfTheIdentity() {
    BigQueryConfig alice = impersonationConfig("alice", ImmutableSet.of());
    BigQueryConfig bob = impersonationConfig("bob", ImmutableSet.of());
    BigQueryConfig carol = impersonationConfig("carol", ImmutableSet.of("analysts"));
    BigQueryConfig dave = impersonationConfig("dave", ImmutableSet.of());

    assertThat(identity(alice).get().getImpersonatedServiceAccount()).hasValue(SA_A);
    // The user mapping wins over the group mapping, which wins over the global account.
    assertThat(identity(bob).get().getImpersonatedServiceAccount()).hasValue(SA_GLOBAL);
    assertThat(identity(carol).get().getImpersonatedServiceAccount()).hasValue(SA_B);
    assertThat(identity(dave).get().getImpersonatedServiceAccount()).hasValue(SA_GLOBAL);
    assertThat(identity(alice)).isNotEqualTo(identity(carol));
    assertThat(identity(alice)).isNotEqualTo(identity(config()));
    // Users that resolve to the same account share the identity.
    assertThat(identity(bob)).isEqualTo(identity(dave));
  }

  private static BigQueryConfig impersonationConfig(String user, ImmutableSet<String> groups) {
    BigQueryConfig config = config();
    when(config.getLoggedInUserName()).thenReturn(user);
    when(config.getLoggedInUserGroups()).thenReturn(groups);
    when(config.getImpersonationServiceAccountsForUsers())
        .thenReturn(Optional.of(ImmutableMap.of("alice", SA_A)));
    when(config.getImpersonationServiceAccountsForGroups())
        .thenReturn(Optional.of(ImmutableMap.of("analysts", SA_B)));
    when(config.getImpersonationServiceAccount()).thenReturn(Optional.of(SA_GLOBAL));
    return config;
  }

  @Test
  public void testCredentialsScopesArePartOfTheIdentity() {
    BigQueryConfig ab = config();
    when(ab.getCredentialsScopes()).thenReturn(Optional.of(ImmutableList.of("a", "b")));
    BigQueryConfig ba = config();
    when(ba.getCredentialsScopes()).thenReturn(Optional.of(ImmutableList.of("b", "a")));
    BigQueryConfig a = config();
    when(a.getCredentialsScopes()).thenReturn(Optional.of(ImmutableList.of("a")));
    BigQueryConfig none = config();
    when(none.getCredentialsScopes()).thenReturn(Optional.of(ImmutableList.of()));

    assertThat(identity(ab)).isEqualTo(identity(ba));
    assertThat(identity(ab)).isNotEqualTo(identity(a));
    assertThat(identity(none)).isNotEqualTo(identity(config()));
  }

  @Test
  public void testUniverseDomainAndQuotaProjectArePartOfTheIdentity() {
    BigQueryConfig config = withAccessToken(TOKEN_A);
    BigQueryCallerIdentity identity =
        BigQueryCallerIdentity.fromConfig(config, Optional.of("googleapis.com"), Optional.of("q"))
            .get();

    assertThat(identity.getUniverseDomain()).hasValue("googleapis.com");
    assertThat(identity.getQuotaProjectId()).hasValue("q");
    assertThat(identity)
        .isEqualTo(
            identity(config)
                .get()
                .withCredentialsMetadata(Optional.of("googleapis.com"), Optional.of("q")));
    assertThat(identity)
        .isNotEqualTo(
            BigQueryCallerIdentity.fromConfig(config, Optional.of("other"), Optional.of("q"))
                .get());
    assertThat(identity)
        .isNotEqualTo(
            BigQueryCallerIdentity.fromConfig(
                    config, Optional.of("googleapis.com"), Optional.empty())
                .get());
  }

  @Test
  public void testHmacSha256Hex() {
    String digest = BigQueryCallerIdentity.hmacSha256Hex(TOKEN_A);

    assertThat(digest).matches("[0-9a-f]{64}");
    assertThat(BigQueryCallerIdentity.hmacSha256Hex(TOKEN_A)).isEqualTo(digest);
    assertThat(BigQueryCallerIdentity.hmacSha256Hex(TOKEN_B)).isNotEqualTo(digest);
    assertThat(BigQueryCallerIdentity.hmacSha256Hex("")).matches("[0-9a-f]{64}");
    assertThrows(
        NullPointerException.class, () -> BigQueryCallerIdentity.hmacSha256Hex((String) null));
    assertThrows(
        NullPointerException.class, () -> BigQueryCallerIdentity.hmacSha256Hex((byte[]) null));
  }

  @Test
  public void testToStringDoesNotRevealSecretsOrAccounts() {
    BigQueryConfig config = impersonationConfig("alice", ImmutableSet.of());
    when(config.getAccessToken()).thenReturn(Optional.of(TOKEN_A));
    when(config.getCredentialsScopes()).thenReturn(Optional.of(ImmutableList.of("scope")));
    String description =
        BigQueryCallerIdentity.fromConfig(config, Optional.of("googleapis.com"), Optional.of("q"))
            .get()
            .toString();

    assertThat(description).contains("ACCESS_TOKEN");
    assertThat(description).doesNotContain(TOKEN_A);
    assertThat(description).doesNotContain(BigQueryCallerIdentity.hmacSha256Hex(TOKEN_A));
    assertThat(description).doesNotContain(SA_A);
    assertThat(description).doesNotContain("scope\"");
  }

  @Test
  public void testEquals() {
    BigQueryCallerIdentity identity = identity(withAccessToken(TOKEN_A)).get();

    assertThat(identity.equals(identity)).isTrue();
    assertThat(identity.equals(null)).isFalse();
    assertThat(identity.equals(TOKEN_A)).isFalse();
  }
}
