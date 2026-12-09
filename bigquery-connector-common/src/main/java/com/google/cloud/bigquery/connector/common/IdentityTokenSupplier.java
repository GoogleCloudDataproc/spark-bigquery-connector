package com.google.cloud.bigquery.connector.common;

import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.IdTokenCredentials;
import com.google.auth.oauth2.IdTokenProvider.Option;
import java.io.IOException;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Optional;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IdentityTokenSupplier implements Serializable {
  private static final Logger log = LoggerFactory.getLogger(IdentityTokenSupplier.class);
  private static final Option FORMAT = Option.FORMAT_FULL;
  private static final Option LICENSE = Option.LICENSES_TRUE;
  private static final Pattern READ_SESSION_ID_PATTERN =
      Pattern.compile("^projects/[^/\\s]+/locations/[^/\\s]+/sessions/[^/\\s]+$");
  private static final long serialVersionUID = 532621593482642874L;

  static boolean isValidReadSessionId(String audience) {
    return audience != null && READ_SESSION_ID_PATTERN.matcher(audience).matches();
  }

  public static Optional<String> fetchIdentityToken(String audience) {
    if (!isValidReadSessionId(audience)) {
      log.debug("Skipping identity token fetch for non-canonical read session audience");
      return Optional.empty();
    }
    try {
      return fetchIdentityToken(audience, GoogleCredentials.getApplicationDefault());
    } catch (IOException | RuntimeException ex) {
      log.info("Unable to obtain identity token");
      log.debug("Exception while fetching identity token", ex);
    }
    return Optional.empty();
  }

  static Optional<String> fetchIdentityToken(String audience, GoogleCredentials googleCredentials) {
    if (!isValidReadSessionId(audience)) {
      log.debug("Skipping identity token fetch for non-canonical read session audience");
      return Optional.empty();
    }
    // The BigQuery Storage Read API only uses Compute Engine VM identity tokens for billing
    // attribution, so skip minting OIDC tokens from other credential types.
    if (!(googleCredentials instanceof ComputeEngineCredentials)) {
      log.debug("Skipping identity token fetch for non-Compute Engine credentials");
      return Optional.empty();
    }
    try {
      IdTokenCredentials idTokenCredentials =
          IdTokenCredentials.newBuilder()
              .setIdTokenProvider((ComputeEngineCredentials) googleCredentials)
              .setTargetAudience(audience)
              .setOptions(Arrays.asList(FORMAT, LICENSE))
              .build();

      return Optional.ofNullable(idTokenCredentials.refreshAccessToken().getTokenValue());
    } catch (IOException | RuntimeException ex) {
      log.info("Unable to obtain identity token");
      log.debug("Exception while fetching identity token", ex);
    }
    return Optional.empty();
  }
}
