/*
 * Copyright 2022 Google Inc. All Rights Reserved.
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
package com.google.cloud.spark.bigquery;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.bigquery.connector.common.UserAgentProvider;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Injector;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.junit.Test;

public class InjectorBuilderTest {

  @Test
  public void testDefaults() {
    SparkSession unused = SparkSession.builder().master("local[1]").getOrCreate();
    Injector injector =
        new InjectorBuilder().withOptions(ImmutableMap.of("table", "foo.bar")).build();
    SparkBigQueryConfig config = injector.getInstance(SparkBigQueryConfig.class);
    assertThat(config.getTableId().getTable()).isEqualTo("bar");
    UserAgentProvider userAgentProvider = injector.getInstance(UserAgentProvider.class);
    assertThat(userAgentProvider.getUserAgent()).contains("v2");
  }

  @Test
  public void testParams() {
    SparkSession spark = SparkSession.builder().master("local[1]").appName("test").getOrCreate();
    ImmutableMap<String, String> options =
        ImmutableMap.<String, String>builder()
            .put("table", "foo.bar")
            .put("GPN", "testUser")
            .build();
    Injector injector =
        new InjectorBuilder()
            .withOptions(options)
            .withCustomDefaults(ImmutableMap.of("writeMethod", "INDIRECT"))
            .withSpark(spark)
            .withDataSourceVersion(DataSourceVersion.V1)
            .withSchema(new StructType())
            .withTableIsMandatory(false)
            .build();
    SparkBigQueryConfig config = injector.getInstance(SparkBigQueryConfig.class);
    assertThat(config.getTableId().getTable()).isEqualTo("bar");
    assertThat(config.getWriteMethod()).isEqualTo(SparkBigQueryConfig.WriteMethod.INDIRECT);
    UserAgentProvider userAgentProvider = injector.getInstance(UserAgentProvider.class);
    assertThat(userAgentProvider.getUserAgent()).contains("v1");
    assertThat(userAgentProvider.getUserAgent()).contains("(GPN:testUser)");
  }

  @Test
  public void testConnectorInfo() {
    SparkSession.builder()
        .master("local[1]")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate();
    ImmutableMap<String, String> options =
        ImmutableMap.<String, String>builder()
            .put("table", "foo.bar")
            .put("GPN", "testUser")
            .build();
    Injector injector = new InjectorBuilder().withOptions(options).build();
    SparkBigQueryConfig config = injector.getInstance(SparkBigQueryConfig.class);
    assertThat(config.getTableId().getTable()).isEqualTo("bar");
    UserAgentProvider userAgentProvider = injector.getInstance(UserAgentProvider.class);
    assertThat(userAgentProvider.getConnectorInfo()).contains("v2");
    assertThat(userAgentProvider.getConnectorInfo()).contains("testUser");
  }

  @Test
  public void testRuntimeSessionPolicyOverrideRejectedAndCwe470Blocked() throws Exception {
    SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("security-test")
            .getOrCreate()
            .newSession();
    Path tempDir = Files.createTempDirectory("sbc-security-test");
    File targetFile = tempDir.resolve("must-not-exist.txt").toFile();
    try {
      // CWE-470: FileOutputStream must be rejected before constructor runs (no file created).
      Injector injector =
          new InjectorBuilder()
              .withSpark(spark)
              .withOptions(
                  ImmutableMap.of(
                      "table",
                      "foo.bar",
                      "gcpAccessTokenProvider",
                      "java.io.FileOutputStream",
                      "gcpAccessTokenProviderConfig",
                      targetFile.getAbsolutePath()))
              .build();
      SparkBigQueryConfig config = injector.getInstance(SparkBigQueryConfig.class);
      IllegalArgumentException cwe470Error =
          assertThrows(IllegalArgumentException.class, config::createCredentials);
      assertThat(cwe470Error).hasMessageThat().contains("does not implement");
      assertThat(targetFile.exists()).isFalse();

      // Policy options cannot be set via runtime spark.conf().set(...) / SQL SET.
      spark.conf().set("spark.datasource.bigquery.restrictCredentialOptionsToStaticConf", "false");
      try {
        Injector policyInjector =
            new InjectorBuilder()
                .withSpark(spark)
                .withOptions(ImmutableMap.of("table", "foo.bar"))
                .build();
        RuntimeException policyError =
            assertThrows(
                RuntimeException.class,
                () -> policyInjector.getInstance(SparkBigQueryConfig.class));
        assertThat(
                Throwables.getCausalChain(policyError).stream()
                    .map(Throwable::getMessage)
                    .filter(
                        msg -> msg != null && msg.contains("cannot be set or modified at runtime"))
                    .findFirst())
            .isPresent();
      } finally {
        spark.conf().unset("spark.datasource.bigquery.restrictCredentialOptionsToStaticConf");
      }
    } finally {
      targetFile.delete();
      Files.deleteIfExists(tempDir);
    }
  }

  @Test
  public void testRuntimeEndpointAndProxyPolicyOverrideRejected() {
    SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("endpoint-proxy-security-test")
            .getOrCreate()
            .newSession();
    spark
        .conf()
        .set("spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf", "false");
    try {
      Injector policyInjector =
          new InjectorBuilder()
              .withSpark(spark)
              .withOptions(ImmutableMap.of("table", "foo.bar"))
              .build();
      RuntimeException policyError =
          assertThrows(
              RuntimeException.class, () -> policyInjector.getInstance(SparkBigQueryConfig.class));
      assertThat(
              Throwables.getCausalChain(policyError).stream()
                  .map(Throwable::getMessage)
                  .filter(
                      msg -> msg != null && msg.contains("cannot be set or modified at runtime"))
                  .findFirst())
          .isPresent();
    } finally {
      spark.conf().unset("spark.datasource.bigquery.restrictEndpointAndProxyOptionsToStaticConf");
    }
  }

  @Test
  public void testRuntimeImpersonationPolicyAndBlankOptionRejected() {
    SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("impersonation-security-test")
            .getOrCreate()
            .newSession();

    // Blank impersonation option must fail closed rather than falling back to default credentials.
    Injector blankInjector =
        new InjectorBuilder()
            .withSpark(spark)
            .withOptions(ImmutableMap.of("table", "foo.bar", "gcpImpersonationServiceAccount", ""))
            .build();
    RuntimeException blankError =
        assertThrows(
            RuntimeException.class, () -> blankInjector.getInstance(SparkBigQueryConfig.class));
    assertThat(
            Throwables.getCausalChain(blankError).stream()
                .map(Throwable::getMessage)
                .filter(msg -> msg != null && msg.contains("must not be empty or blank"))
                .findFirst())
        .isPresent();

    // Impersonation policy option cannot be set via runtime spark.conf().set(...) / SQL SET.
    spark.conf().set("spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf", "false");
    try {
      Injector policyInjector =
          new InjectorBuilder()
              .withSpark(spark)
              .withOptions(ImmutableMap.of("table", "foo.bar"))
              .build();
      RuntimeException policyError =
          assertThrows(
              RuntimeException.class, () -> policyInjector.getInstance(SparkBigQueryConfig.class));
      assertThat(
              Throwables.getCausalChain(policyError).stream()
                  .map(Throwable::getMessage)
                  .filter(
                      msg -> msg != null && msg.contains("cannot be set or modified at runtime"))
                  .findFirst())
          .isPresent();
    } finally {
      spark.conf().unset("spark.datasource.bigquery.restrictImpersonationOptionsToStaticConf");
    }
  }
}
