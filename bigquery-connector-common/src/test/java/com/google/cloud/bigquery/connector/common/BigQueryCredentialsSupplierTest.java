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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.client.json.GenericJson;
import com.google.api.client.json.gson.GsonFactory;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.gson.stream.MalformedJsonException;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.*;
import org.junit.Test;
import org.mockito.Mockito;

public class BigQueryCredentialsSupplierTest {

  // Taken from
  // https://github.com/googleapis/google-auth-library-java/blob/a329c4171735c3d4ee574978e6c3742b96c01f74/oauth2_http/javatests/com/google/auth/oauth2/ServiceAccountCredentialsTest.java
  // As this code is private it cannot be directly used.

  static final String PRIVATE_KEY_PKCS8 =
      "-----BEGIN PRIVATE KEY-----\n"
          + "MIICdgIBADANBgkqhkiG9w0BAQEFAASCAmAwggJcAgEAAoGBALX0PQoe1igW12i"
          + "kv1bN/r9lN749y2ijmbc/mFHPyS3hNTyOCjDvBbXYbDhQJzWVUikh4mvGBA07qTj79Xc3yBDfKP2IeyYQIFe0t0"
          + "zkd7R9Zdn98Y2rIQC47aAbDfubtkU1U72t4zL11kHvoa0/RuFZjncvlr42X7be7lYh4p3NAgMBAAECgYASk5wDw"
          + "4Az2ZkmeuN6Fk/y9H+Lcb2pskJIXjrL533vrDWGOC48LrsThMQPv8cxBky8HFSEklPpkfTF95tpD43iVwJRB/Gr"
          + "CtGTw65IfJ4/tI09h6zGc4yqvIo1cHX/LQ+SxKLGyir/dQM925rGt/VojxY5ryJR7GLbCzxPnJm/oQJBANwOCO6"
          + "D2hy1LQYJhXh7O+RLtA/tSnT1xyMQsGT+uUCMiKS2bSKx2wxo9k7h3OegNJIu1q6nZ6AbxDK8H3+d0dUCQQDTrP"
          + "SXagBxzp8PecbaCHjzNRSQE2in81qYnrAFNB4o3DpHyMMY6s5ALLeHKscEWnqP8Ur6X4PvzZecCWU9BKAZAkAut"
          + "LPknAuxSCsUOvUfS1i87ex77Ot+w6POp34pEX+UWb+u5iFn2cQacDTHLV1LtE80L8jVLSbrbrlH43H0DjU5AkEA"
          + "gidhycxS86dxpEljnOMCw8CKoUBd5I880IUahEiUltk7OLJYS/Ts1wbn3kPOVX3wyJs8WBDtBkFrDHW2ezth2QJ"
          + "ADj3e1YhMVdjJW5jqwlD/VNddGjgzyunmiZg0uOXsHXbytYmsA545S8KRQFaJKFXYYFo2kOjqOiC1T2cAzMDjCQ"
          + "==\n-----END PRIVATE KEY-----\n";
  private static final String TYPE = "service_account";
  private static final String CLIENT_EMAIL =
      "36680232662-vrd7ji19qe3nelgchd0ah2csanun6bnr@developer.gserviceaccount.com";
  private static final String CLIENT_ID =
      "36680232662-vrd7ji19qe3nelgchd0ah2csanun6bnr.apps.googleusercontent.com";
  private static final String PRIVATE_KEY_ID = "d84a4fefcf50791d4a90f2d7af17469d6282df9d";
  private static final String ACCESS_TOKEN = "1/MkSJoj1xsli0AccessToken_NKPY2";
  private static final Collection<String> SCOPES = Collections.singletonList("dummy.scope");
  private static final String QUOTA_PROJECT = "sample-quota-project-id";
  private static final Optional<URI> optionalProxyURI =
      Optional.of(URI.create("http://bq-connector-host:1234"));
  private static final Optional<String> optionalProxyUserName = Optional.of("credential-user");
  private static final Optional<String> optionalProxyPassword = Optional.of("credential-password");
  public static final String IMPERSONATED_GLOBAL =
      "impersonated-global@developer.gserviceaccount.com";
  public static final String IMPERSONATED_A = "impersonated-a@developer.gserviceaccount.com";
  public static final String IMPERSONATED_B = "impersonated-b@developer.gserviceaccount.com";

  private static final String TEST_UNIVERSE_DOMAIN = "test-universe-domain";

  @Test
  public void testCredentialsFromAccessToken() {
    Credentials nonProxyCredentials =
        new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.of(ACCESS_TOKEN),
                Optional.empty(),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())
            .getCredentials();

    Credentials proxyCredentials =
        new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.of(ACCESS_TOKEN),
                Optional.empty(),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                optionalProxyURI,
                optionalProxyUserName,
                optionalProxyPassword)
            .getCredentials();

    // the output should be same for both proxyCredentials and nonProxyCredentials
    Arrays.asList(nonProxyCredentials, proxyCredentials).stream()
        .forEach(
            credentials -> {
              assertThat(credentials).isInstanceOf(GoogleCredentials.class);
              GoogleCredentials googleCredentials = (GoogleCredentials) credentials;
              assertThat(googleCredentials.getAccessToken().getTokenValue())
                  .isEqualTo(ACCESS_TOKEN);
            });
  }

  @Test
  public void testCredentialsFromKey() throws Exception {
    String json = createServiceAccountJson("key");
    String credentialsKey =
        Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));

    Credentials nonProxyCredentials =
        new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(credentialsKey),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())
            .getCredentials();

    Credentials proxyCredentials =
        new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(credentialsKey),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                optionalProxyURI,
                optionalProxyUserName,
                optionalProxyPassword)
            .getCredentials();

    // the output should be same for both proxyCredentials and nonProxyCredentials
    Arrays.asList(nonProxyCredentials, proxyCredentials).stream()
        .forEach(
            credentials -> {
              assertThat(credentials).isInstanceOf(ServiceAccountCredentials.class);
              ServiceAccountCredentials serviceAccountCredentials =
                  (ServiceAccountCredentials) credentials;
              assertThat(serviceAccountCredentials.getProjectId()).isEqualTo("key");
              assertThat(serviceAccountCredentials.getClientEmail()).isEqualTo(CLIENT_EMAIL);
              assertThat(serviceAccountCredentials.getClientId()).isEqualTo(CLIENT_ID);
              assertThat(serviceAccountCredentials.getQuotaProjectId()).isEqualTo(QUOTA_PROJECT);
            });
  }

  @Test
  public void testCredentialsFromKeyWithErrors() throws Exception {
    String json = createServiceAccountJson("key");
    String credentialsKey =
        Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));

    IllegalArgumentException exceptionWithPassword =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryCredentialsSupplier(
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(credentialsKey),
                        Optional.empty(),
                        null,
                        null,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        optionalProxyURI,
                        Optional.empty(),
                        optionalProxyPassword)
                    .getCredentials());

    IllegalArgumentException exceptionWithUserName =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryCredentialsSupplier(
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(credentialsKey),
                        Optional.empty(),
                        null,
                        null,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        optionalProxyURI,
                        optionalProxyUserName,
                        Optional.empty())
                    .getCredentials());

    Arrays.asList(exceptionWithPassword, exceptionWithUserName).stream()
        .forEach(
            exception -> {
              assertThat(exception)
                  .hasMessageThat()
                  .contains(
                      "Both proxyUsername and proxyPassword should be defined or not defined together");
            });
  }

  @Test
  public void testCredentialsFromFile() throws Exception {
    String json = createServiceAccountJson("file");
    File credentialsFile = File.createTempFile("dummy-credentials", ".json");
    credentialsFile.deleteOnExit();
    Files.write(credentialsFile.toPath(), json.getBytes(StandardCharsets.UTF_8));

    Credentials nonProxyCredentials =
        new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(credentialsFile.getAbsolutePath()),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())
            .getCredentials();

    Credentials proxyCredentials =
        new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(credentialsFile.getAbsolutePath()),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                optionalProxyURI,
                optionalProxyUserName,
                optionalProxyPassword)
            .getCredentials();

    // the output should be same for both proxyCredentials and nonProxyCredentials
    Arrays.asList(nonProxyCredentials, proxyCredentials).stream()
        .forEach(
            credentials -> {
              assertThat(credentials).isInstanceOf(ServiceAccountCredentials.class);
              ServiceAccountCredentials serviceAccountCredentials =
                  (ServiceAccountCredentials) credentials;
              assertThat(serviceAccountCredentials.getProjectId()).isEqualTo("file");
              assertThat(serviceAccountCredentials.getClientEmail()).isEqualTo(CLIENT_EMAIL);
              assertThat(serviceAccountCredentials.getClientId()).isEqualTo(CLIENT_ID);
              assertThat(serviceAccountCredentials.getQuotaProjectId()).isEqualTo(QUOTA_PROJECT);
            });
  }

  @Test
  public void testAccessTokenProviderConfigDefaultFallback() {
    Credentials credentials =
        new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.of("/dummy/credentials/path.json"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())
            .getCredentials();

    assertThat(credentials).isInstanceOf(AccessTokenProviderCredentials.class);
    AccessTokenProvider provider =
        ((AccessTokenProviderCredentials) credentials).getAccessTokenProvider();
    assertThat(provider).isInstanceOf(FileCredentialsAccessTokenProvider.class);
    assertThat(((FileCredentialsAccessTokenProvider) provider).getCredentialsPath())
        .isEqualTo("/dummy/credentials/path.json");
  }

  public static class DummyAccessTokenProvider implements AccessTokenProvider {
    @Override
    public AccessToken getAccessToken() {
      return new AccessToken("dummy-token", null);
    }
  }

  @Test
  public void testAccessTokenProviderAllowlistEnforcement() {
    // Empty allowlist (Optional.of(emptySet)) denies both explicit and implicit fallback providers.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.of("/dummy/credentials/path.json"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(ImmutableSet.of())));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BigQueryCredentialsSupplier(
                Optional.of(DummyAccessTokenProvider.class.getName()),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(ImmutableSet.of())));

    // Allowlisting only DummyAccessTokenProvider permits it and blocks
    // FileCredentialsAccessTokenProvider.
    Credentials allowed =
        new BigQueryCredentialsSupplier(
                Optional.of(DummyAccessTokenProvider.class.getName()),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(ImmutableSet.of(DummyAccessTokenProvider.class.getName())))
            .getCredentials();
    assertThat(((AccessTokenProviderCredentials) allowed).getAccessTokenProvider())
        .isInstanceOf(DummyAccessTokenProvider.class);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BigQueryCredentialsSupplier(
                Optional.empty(),
                Optional.of("/dummy/credentials/path.json"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(ImmutableSet.of(DummyAccessTokenProvider.class.getName()))));
  }

  @Test
  public void testCredentialsFromFileWithErrors() throws Exception {
    String json = createServiceAccountJson("file");
    File credentialsFile = File.createTempFile("dummy-credentials", ".json");
    credentialsFile.deleteOnExit();
    Files.write(credentialsFile.toPath(), json.getBytes(StandardCharsets.UTF_8));

    IllegalArgumentException exceptionWithPassword =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryCredentialsSupplier(
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(credentialsFile.getAbsolutePath()),
                        null,
                        null,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        optionalProxyURI,
                        Optional.empty(),
                        optionalProxyPassword)
                    .getCredentials());

    IllegalArgumentException exceptionWithUserName =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new BigQueryCredentialsSupplier(
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(credentialsFile.getAbsolutePath()),
                        null,
                        null,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        optionalProxyURI,
                        optionalProxyUserName,
                        Optional.empty())
                    .getCredentials());

    Arrays.asList(exceptionWithPassword, exceptionWithUserName).stream()
        .forEach(
            exception -> {
              assertThat(exception)
                  .hasMessageThat()
                  .contains(
                      "Both proxyUsername and proxyPassword should be defined or not defined together");
            });
  }

  private String createServiceAccountJson(String projectId) throws Exception {
    GenericJson json = new GenericJson();
    json.setFactory(GsonFactory.getDefaultInstance());
    json.put("type", TYPE);
    json.put("client_id", CLIENT_ID);
    json.put("client_email", CLIENT_EMAIL);
    json.put("private_key", PRIVATE_KEY_PKCS8);
    json.put("private_key_id", PRIVATE_KEY_ID);
    json.put("project_id", projectId);
    json.put("quota_project_id", QUOTA_PROJECT);
    json.put("universe_domain", TEST_UNIVERSE_DOMAIN);
    return json.toPrettyString();
  }

  Credentials createImpersonatedCredentials(
      String loggedInUserName,
      Set<String> loggedInUserGroups,
      Map<String, String> userMappings,
      Map<String, String> groupMappings,
      String globalImpersonated) {
    return new BigQueryCredentialsSupplier(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            loggedInUserName,
            loggedInUserGroups,
            Optional.ofNullable(userMappings),
            Optional.ofNullable(groupMappings),
            Optional.ofNullable(globalImpersonated),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty())
        .getCredentials();
  }

  @Test
  public void testSingleServiceAccountImpersonation() throws Exception {
    ImpersonatedCredentials credentials =
        (ImpersonatedCredentials)
            createImpersonatedCredentials(null, null, null, null, IMPERSONATED_GLOBAL);
    assertThat(credentials.getSourceCredentials())
        .isEqualTo(GoogleCredentials.getApplicationDefault());
    assertThat(credentials.getAccount()).isEqualTo(IMPERSONATED_GLOBAL);
  }

  @Test
  public void testImpersonationForUsers() throws Exception {
    Map<String, String> userMappings =
        new HashMap<String, String>() {
          {
            put("alice", IMPERSONATED_A);
            put("bob", IMPERSONATED_B);
          }
        };
    Map<String, String> expected =
        new HashMap<String, String>() {
          {
            put("alice", IMPERSONATED_A);
            put("bob", IMPERSONATED_B);
            put("charlie", IMPERSONATED_GLOBAL); // Fallback
          }
        };
    for (Map.Entry<String, String> entry : expected.entrySet()) {
      ImpersonatedCredentials credentials =
          (ImpersonatedCredentials)
              createImpersonatedCredentials(
                  entry.getKey(), null, userMappings, null, IMPERSONATED_GLOBAL);
      assertThat(credentials.getSourceCredentials())
          .isEqualTo(GoogleCredentials.getApplicationDefault());
      assertThat(credentials.getAccount()).isEqualTo(entry.getValue());
    }
  }

  @Test
  public void testImpersonationForGroups() throws Exception {
    Map<String, String> groupMappings =
        new HashMap<String, String>() {
          {
            put("group1", IMPERSONATED_A);
            put("group2", IMPERSONATED_B);
          }
        };
    Map<String, String> expected =
        new HashMap<String, String>() {
          {
            put("group1", IMPERSONATED_A);
            put("group2", IMPERSONATED_B);
            put("group3", IMPERSONATED_GLOBAL); // Fallback
          }
        };
    for (Map.Entry<String, String> entry : expected.entrySet()) {
      ImpersonatedCredentials credentials =
          (ImpersonatedCredentials)
              createImpersonatedCredentials(
                  null,
                  new HashSet<>(Arrays.asList(entry.getKey())),
                  null,
                  groupMappings,
                  IMPERSONATED_GLOBAL);
      assertThat(credentials.getSourceCredentials())
          .isEqualTo(GoogleCredentials.getApplicationDefault());
      assertThat(credentials.getAccount()).isEqualTo(entry.getValue());
    }
  }

  /** Check that the user mappings take precedence over the group mappings. */
  @Test
  public void testImpersonationForUsersAndGroups() throws Exception {
    Map<String, String> userMappings =
        new HashMap<String, String>() {
          {
            put("alice", IMPERSONATED_A);
          }
        };
    Map<String, String> groupMappings =
        new HashMap<String, String>() {
          {
            put("group1", IMPERSONATED_B);
          }
        };
    ImpersonatedCredentials credentials =
        (ImpersonatedCredentials)
            createImpersonatedCredentials(
                "alice",
                new HashSet<>(Arrays.asList("group1")),
                userMappings,
                groupMappings,
                IMPERSONATED_GLOBAL);
    assertThat(credentials.getSourceCredentials())
        .isEqualTo(GoogleCredentials.getApplicationDefault());
    assertThat(credentials.getAccount()).isEqualTo(IMPERSONATED_A);
  }

  @Test
  public void testEmptyOrBlankImpersonationServiceAccountThrows() {
    for (String blankValue : Arrays.asList("", "   ")) {
      IllegalArgumentException globalError =
          assertThrows(
              IllegalArgumentException.class,
              () -> createImpersonatedCredentials(null, null, null, null, blankValue));
      assertThat(globalError).hasMessageThat().contains("must not be empty or blank");

      Map<String, String> blankUserMap = Collections.singletonMap("alice", blankValue);
      IllegalArgumentException userError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  createImpersonatedCredentials(
                      "alice", null, blankUserMap, null, IMPERSONATED_GLOBAL));
      assertThat(userError).hasMessageThat().contains("must not be empty or blank");

      Map<String, String> blankGroupMap = Collections.singletonMap("group1", blankValue);
      IllegalArgumentException groupError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  createImpersonatedCredentials(
                      null,
                      Collections.singleton("group1"),
                      null,
                      blankGroupMap,
                      IMPERSONATED_GLOBAL));
      assertThat(groupError).hasMessageThat().contains("must not be empty or blank");
    }

    Map<String, String> nullUserValueMap = Collections.singletonMap("alice", null);
    IllegalArgumentException nullUserError =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createImpersonatedCredentials(
                    "alice", null, nullUserValueMap, null, IMPERSONATED_GLOBAL));
    assertThat(nullUserError).hasMessageThat().contains("must not be empty or blank");

    Map<String, String> nullGroupValueMap = Collections.singletonMap("group1", null);
    IllegalArgumentException nullGroupError =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createImpersonatedCredentials(
                    null,
                    Collections.singleton("group1"),
                    null,
                    nullGroupValueMap,
                    IMPERSONATED_GLOBAL));
    assertThat(nullGroupError).hasMessageThat().contains("must not be empty or blank");

    for (String blankKey : Arrays.asList(null, "", "   ")) {
      IllegalArgumentException blankUserKeyError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  createImpersonatedCredentials(
                      "alice",
                      null,
                      Collections.singletonMap(blankKey, IMPERSONATED_A),
                      null,
                      null));
      assertThat(blankUserKeyError).hasMessageThat().contains("non-empty");

      IllegalArgumentException blankGroupKeyError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  createImpersonatedCredentials(
                      null,
                      Collections.singleton("group1"),
                      null,
                      Collections.singletonMap(blankKey, IMPERSONATED_A),
                      null));
      assertThat(blankGroupKeyError).hasMessageThat().contains("non-empty");
    }
  }

  @Test
  public void testFallbackToDefault() throws Exception {
    BigQueryCredentialsSupplier supplier =
        new BigQueryCredentialsSupplier(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            null,
            null,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());
    Credentials credentials = supplier.getCredentials();
    assertThat(credentials).isEqualTo(GoogleCredentials.getApplicationDefault());
  }

  @Test
  public void testExceptionIsThrownOnFile() throws Exception {
    UncheckedIOException e =
        assertThrows(
            UncheckedIOException.class,
            () -> {
              new BigQueryCredentialsSupplier(
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.of("/no/such/file"),
                  null,
                  null,
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty());
            });
    assertThat(e.getMessage()).isEqualTo("Failed to create Credentials from file");
    assertThat(e.getCause()).isInstanceOf(FileNotFoundException.class);
  }

  @Test
  public void testExceptionIsThrownOnKey() throws Exception {
    UncheckedIOException e =
        assertThrows(
            UncheckedIOException.class,
            () -> {
              new BigQueryCredentialsSupplier(
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.of("bm8ga2V5IGhlcmU="), // "no key here"
                  Optional.empty(),
                  null,
                  null,
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty());
            });
    assertThat(e.getMessage()).isEqualTo("Failed to create Credentials from key");
    assertThat(e.getCause()).isInstanceOf(MalformedJsonException.class);
  }

  @Test
  public void testCustomScopes() throws Exception {
    String json = createServiceAccountJson("key");
    String credentialsKey =
        Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));

    BigQueryCredentialsSupplier supplier =
        new BigQueryCredentialsSupplier(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(credentialsKey),
            Optional.empty(),
            null,
            null,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(ImmutableList.of("http://www.googleapis.com/foo/bar")),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());
    Credentials credentials = supplier.getCredentials();
    assertThat(credentials).isInstanceOf(ServiceAccountCredentials.class);
    ServiceAccountCredentials sac = (ServiceAccountCredentials) credentials;
    assertThat(sac.getScopes()).containsExactly("http://www.googleapis.com/foo/bar");
  }

  @Test
  public void testUniverseDomain() throws Exception {
    String json = createServiceAccountJson("key");
    String credentialsKey =
        Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));

    BigQueryCredentialsSupplier supplier =
        new BigQueryCredentialsSupplier(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(credentialsKey),
            Optional.empty(),
            null,
            null,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());

    Credentials credentials = supplier.getCredentials();
    assertThat(supplier.getUniverseDomain()).isEqualTo(TEST_UNIVERSE_DOMAIN);
    assertThat(credentials.getUniverseDomain()).isEqualTo(TEST_UNIVERSE_DOMAIN);
  }

  @Test
  public void testDefaultUniverseDomain() throws Exception {
    BigQueryCredentialsSupplier supplier =
        new BigQueryCredentialsSupplier(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            null,
            null,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());

    Credentials credentials = supplier.getCredentials();
    assertThat(supplier.getUniverseDomain()).isEqualTo(Credentials.GOOGLE_DEFAULT_UNIVERSE);
  }

  @Test
  public void testUniverseDomainOnFailure() throws Exception {
    BigQueryCredentialsSupplier supplier =
        new BigQueryCredentialsSupplier(
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            null,
            null,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());
    BigQueryCredentialsSupplier spySupplier = Mockito.spy(supplier);
    Credentials credentials = mock(Credentials.class);
    when(spySupplier.getCredentials()).thenReturn(credentials);
    doThrow(new IOException()).when(credentials).getUniverseDomain();
    assertThat(spySupplier.getUniverseDomain()).isEqualTo(Credentials.GOOGLE_DEFAULT_UNIVERSE);
  }

  private static BigQueryCredentialsSupplier createSupplier(
      Optional<String> accessTokenProviderFQCN,
      Optional<String> accessTokenProviderConfig,
      Optional<String> accessToken,
      Optional<String> credentialsKey,
      Optional<String> credentialsFile) {
    return new BigQueryCredentialsSupplier(
        accessTokenProviderFQCN,
        accessTokenProviderConfig,
        accessToken,
        credentialsKey,
        credentialsFile,
        null,
        null,
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty());
  }

  private File createCredentialsFile(String projectId) throws Exception {
    File credentialsFile = File.createTempFile("dummy-credentials", ".json");
    credentialsFile.deleteOnExit();
    Files.write(
        credentialsFile.toPath(),
        createServiceAccountJson(projectId).getBytes(StandardCharsets.UTF_8));
    return credentialsFile;
  }

  @Test
  public void testCallerIdentityFromAccessToken() {
    BigQueryCredentialsSupplier supplier =
        createSupplier(
            Optional.empty(),
            Optional.empty(),
            Optional.of(ACCESS_TOKEN),
            Optional.empty(),
            Optional.empty());

    Optional<BigQueryCallerIdentity> identity = supplier.getCallerIdentity();

    assertThat(identity).isPresent();
    assertThat(identity.get().getAuthSource())
        .isEqualTo(BigQueryCallerIdentity.AuthSource.ACCESS_TOKEN);
    assertThat(identity.get().getUniverseDomain()).hasValue(Credentials.GOOGLE_DEFAULT_UNIVERSE);
    assertThat(identity.get().getQuotaProjectId()).isEmpty();
    assertThat(identity.get().toString()).doesNotContain(ACCESS_TOKEN);
    assertThat(supplier.getCallerIdentity()).isSameInstanceAs(identity);
    assertThat(
            createSupplier(
                    Optional.empty(),
                    Optional.empty(),
                    Optional.of(ACCESS_TOKEN),
                    Optional.empty(),
                    Optional.empty())
                .getCallerIdentity())
        .isEqualTo(identity);
    assertThat(
            createSupplier(
                    Optional.empty(),
                    Optional.empty(),
                    Optional.of(ACCESS_TOKEN + "-other"),
                    Optional.empty(),
                    Optional.empty())
                .getCallerIdentity())
        .isNotEqualTo(identity);
  }

  @Test
  public void testCallerIdentityFromKeyIncludesCredentialsMetadata() throws Exception {
    String credentialsKey =
        Base64.getEncoder()
            .encodeToString(createServiceAccountJson("key").getBytes(StandardCharsets.UTF_8));
    String otherCredentialsKey =
        Base64.getEncoder()
            .encodeToString(createServiceAccountJson("other").getBytes(StandardCharsets.UTF_8));

    BigQueryCallerIdentity identity =
        createSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(credentialsKey),
                Optional.empty())
            .getCallerIdentity()
            .get();

    assertThat(identity.getAuthSource())
        .isEqualTo(BigQueryCallerIdentity.AuthSource.CREDENTIALS_KEY);
    assertThat(identity.getUniverseDomain()).hasValue(TEST_UNIVERSE_DOMAIN);
    assertThat(identity.getQuotaProjectId()).hasValue(QUOTA_PROJECT);
    assertThat(identity.toString()).doesNotContain(credentialsKey);
    assertThat(
            createSupplier(
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.of(otherCredentialsKey),
                    Optional.empty())
                .getCallerIdentity()
                .get())
        .isNotEqualTo(identity);
  }

  @Test
  public void testCallerIdentityFromFileMatchesTheConfigIdentity() throws Exception {
    String path = createCredentialsFile("file").getAbsolutePath();
    BigQueryConfig config = mock(BigQueryConfig.class);
    when(config.getCredentialsFile()).thenReturn(Optional.of(path));

    Optional<BigQueryCallerIdentity> identity =
        createSupplier(
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(path))
            .getCallerIdentity();

    assertThat(identity.get().getAuthSource())
        .isEqualTo(BigQueryCallerIdentity.AuthSource.CREDENTIALS_FILE);
    assertThat(identity)
        .isEqualTo(
            BigQueryCallerIdentity.fromConfig(
                config, Optional.of(TEST_UNIVERSE_DOMAIN), Optional.of(QUOTA_PROJECT)));
    assertThat(
            createSupplier(
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.of(createCredentialsFile("file").getAbsolutePath()))
                .getCallerIdentity())
        .isNotEqualTo(identity);
  }

  @Test
  public void testCallerIdentityForAccessTokenProviders() throws Exception {
    String path = createCredentialsFile("provider").getAbsolutePath();

    Optional<BigQueryCallerIdentity> fileProviderIdentity =
        createSupplier(
                Optional.empty(),
                Optional.of(path),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())
            .getCallerIdentity();
    assertThat(fileProviderIdentity.get().getAuthSource())
        .isEqualTo(BigQueryCallerIdentity.AuthSource.ACCESS_TOKEN_PROVIDER_FILE);

    // The provider only reads the file when it needs a token, so the file may not exist yet.
    assertThat(
            createSupplier(
                    Optional.empty(),
                    Optional.of("/dummy/credentials/path.json"),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty())
                .getCallerIdentity())
        .isEmpty();

    // The principal of a custom provider is unknown, so it must not share caches.
    assertThat(
            createSupplier(
                    Optional.of(
                        "com.google.cloud.bigquery.connector.common.integration"
                            + ".DefaultCredentialsDelegateAccessTokenProvider"),
                    Optional.of("config"),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty())
                .getCallerIdentity())
        .isEmpty();
  }

  @Test
  public void testCallerIdentityIncludesTheImpersonatedServiceAccount() {
    Map<String, String> userMappings = new HashMap<>();
    userMappings.put("alice", IMPERSONATED_A);
    Map<String, String> groupMappings = new HashMap<>();
    groupMappings.put("group-b", IMPERSONATED_B);

    BigQueryCredentialsSupplier alice =
        createImpersonatingSupplier(
            "alice", ImmutableSet.of("group-b"), userMappings, groupMappings);
    BigQueryCredentialsSupplier bob =
        createImpersonatingSupplier("bob", ImmutableSet.of("group-b"), userMappings, groupMappings);
    BigQueryCredentialsSupplier charlie =
        createImpersonatingSupplier("charlie", ImmutableSet.of(), userMappings, groupMappings);

    assertThat(alice.getImpersonatedServiceAccount()).hasValue(IMPERSONATED_A);
    assertThat(alice.getCallerIdentity().get().getImpersonatedServiceAccount())
        .hasValue(IMPERSONATED_A);
    // An unmapped user falls back to the group mapping, then to the global service account.
    assertThat(bob.getImpersonatedServiceAccount()).hasValue(IMPERSONATED_B);
    assertThat(charlie.getImpersonatedServiceAccount()).hasValue(IMPERSONATED_GLOBAL);
    assertThat(alice.getCallerIdentity()).isNotEqualTo(bob.getCallerIdentity());
    assertThat(bob.getCallerIdentity()).isNotEqualTo(charlie.getCallerIdentity());
  }

  private static BigQueryCredentialsSupplier createImpersonatingSupplier(
      String user,
      Set<String> groups,
      Map<String, String> userMappings,
      Map<String, String> groupMappings) {
    return new BigQueryCredentialsSupplier(
        Optional.empty(),
        Optional.empty(),
        Optional.of(ACCESS_TOKEN),
        Optional.empty(),
        Optional.empty(),
        user,
        groups,
        Optional.of(userMappings),
        Optional.of(groupMappings),
        Optional.of(IMPERSONATED_GLOBAL),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty());
  }

  @Test
  public void testResolveServiceAccountToImpersonate() {
    Optional<Map<String, String>> users = Optional.of(ImmutableMap.of("alice", IMPERSONATED_A));
    Optional<Map<String, String>> groups = Optional.of(ImmutableMap.of("group-b", IMPERSONATED_B));

    assertThat(
            BigQueryCredentialsSupplier.resolveServiceAccountToImpersonate(
                "alice",
                ImmutableSet.of("group-b"),
                users,
                groups,
                Optional.of(IMPERSONATED_GLOBAL)))
        .hasValue(IMPERSONATED_A);
    assertThat(
            BigQueryCredentialsSupplier.resolveServiceAccountToImpersonate(
                "bob", ImmutableSet.of("group-b"), users, groups, Optional.of(IMPERSONATED_GLOBAL)))
        .hasValue(IMPERSONATED_B);
    assertThat(
            BigQueryCredentialsSupplier.resolveServiceAccountToImpersonate(
                null, null, users, groups, Optional.of(IMPERSONATED_GLOBAL)))
        .hasValue(IMPERSONATED_GLOBAL);
    assertThat(
            BigQueryCredentialsSupplier.resolveServiceAccountToImpersonate(
                "bob", ImmutableSet.of(), users, groups, Optional.empty()))
        .isEmpty();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryCredentialsSupplier.resolveServiceAccountToImpersonate(
                "bob", ImmutableSet.of(), users, groups, Optional.of("")));
  }

  @Test
  public void testResolveEffectiveAccessTokenProviderFQCN() {
    assertThat(
            BigQueryCredentialsSupplier.resolveEffectiveAccessTokenProviderFQCN(
                Optional.of("com.example.Provider"), Optional.of("config")))
        .hasValue("com.example.Provider");
    assertThat(
            BigQueryCredentialsSupplier.resolveEffectiveAccessTokenProviderFQCN(
                Optional.empty(), Optional.of("config")))
        .hasValue(FileCredentialsAccessTokenProvider.class.getName());
    assertThat(
            BigQueryCredentialsSupplier.resolveEffectiveAccessTokenProviderFQCN(
                Optional.empty(), Optional.empty()))
        .isEmpty();
  }
}
