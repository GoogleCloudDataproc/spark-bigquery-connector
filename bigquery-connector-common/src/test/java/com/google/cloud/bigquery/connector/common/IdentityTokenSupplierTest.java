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
package com.google.cloud.bigquery.connector.common;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.ExternalAccountCredentials;
import com.google.auth.oauth2.IdToken;
import com.google.auth.oauth2.IdTokenProvider.Option;
import com.google.auth.oauth2.ServiceAccountCredentials;
import java.util.Arrays;
import java.util.Optional;
import org.junit.Test;

public class IdentityTokenSupplierTest {

  private static final String VALID_READ_SESSION_ID =
      "projects/my-project/locations/us/sessions/my-session";

  @Test
  public void fetchesTokenForValidSessionIdWithComputeEngineCredentials() throws Exception {
    ComputeEngineCredentials credentials = mock(ComputeEngineCredentials.class);
    IdToken idToken = mock(IdToken.class);
    when(idToken.getTokenValue()).thenReturn("signed-vm-jwt");
    when(credentials.idTokenWithAudience(
            eq(VALID_READ_SESSION_ID), eq(Arrays.asList(Option.FORMAT_FULL, Option.LICENSES_TRUE))))
        .thenReturn(idToken);

    Optional<String> token =
        IdentityTokenSupplier.fetchIdentityToken(VALID_READ_SESSION_ID, credentials);

    assertThat(token).hasValue("signed-vm-jwt");
    verify(credentials)
        .idTokenWithAudience(
            eq(VALID_READ_SESSION_ID), eq(Arrays.asList(Option.FORMAT_FULL, Option.LICENSES_TRUE)));
  }

  @Test
  public void skipsTokenFetchForNonComputeEngineCredentials() throws Exception {
    ServiceAccountCredentials saCredentials = mock(ServiceAccountCredentials.class);
    IdToken idToken = mock(IdToken.class);
    when(idToken.getTokenValue()).thenReturn("sa-jwt");
    when(saCredentials.idTokenWithAudience(anyString(), any())).thenReturn(idToken);

    ExternalAccountCredentials externalCredentials = mock(ExternalAccountCredentials.class);

    assertThat(IdentityTokenSupplier.fetchIdentityToken(VALID_READ_SESSION_ID, saCredentials))
        .isEmpty();
    assertThat(IdentityTokenSupplier.fetchIdentityToken(VALID_READ_SESSION_ID, externalCredentials))
        .isEmpty();
    verifyNoInteractions(saCredentials);
    verifyNoInteractions(externalCredentials);
  }

  @Test
  public void skipsTokenFetchForInvalidReadSessionAudiences() throws Exception {
    ComputeEngineCredentials credentials = mock(ComputeEngineCredentials.class);
    IdToken idToken = mock(IdToken.class);
    when(idToken.getTokenValue()).thenReturn("signed-vm-jwt");
    when(credentials.idTokenWithAudience(anyString(), any())).thenReturn(idToken);

    for (String invalidAudience :
        Arrays.asList(
            null,
            "",
            "https://target.example.com",
            "projects/p/locations/us/sessions/s/streams/0",
            "projects/p/locations/us",
            "projects/p/locations/us/sessions/s/extra",
            "projects/p/locations/us/sessions/s with space")) {
      assertThat(IdentityTokenSupplier.fetchIdentityToken(invalidAudience, credentials)).isEmpty();
    }
    verifyNoInteractions(credentials);
  }
}
