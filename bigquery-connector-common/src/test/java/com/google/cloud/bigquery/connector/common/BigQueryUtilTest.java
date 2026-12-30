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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.auth.Credentials;
import com.google.auth.oauth2.UserCredentials;
import com.google.cloud.bigquery.BigLakeConfiguration;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Clustering;
import com.google.cloud.bigquery.ExternalTableDefinition;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.Field.Mode;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.HivePartitioningOptions;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.PolicyTags;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.cloud.bigquery.RangePartitioning;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.bigquery.ViewDefinition;
import com.google.cloud.bigquery.storage.v1.Exceptions.AppendSerializationError;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.cloud.bigquery.storage.v1.ReadSession.TableReadOptions;
import com.google.cloud.bigquery.storage.v1.ReadStream;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamConstants;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.Test;

public class BigQueryUtilTest {

  private static final TableId TABLE_ID =
      TableId.of("test.org:test-project", "test_dataset", "test_table");
  private static final String FULLY_QUALIFIED_TABLE =
      "test.org:test-project.test_dataset.test_table";

  private static int serializedStringPayloadSize(String value) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
      output.writeObject(value);
    }
    byte[] serialized = bytes.toByteArray();
    byte typeCode = serialized[2 * Short.BYTES];
    int lengthBytes;
    if (typeCode == ObjectStreamConstants.TC_STRING) {
      lengthBytes = Short.BYTES;
    } else if (typeCode == ObjectStreamConstants.TC_LONGSTRING) {
      lengthBytes = Long.BYTES;
    } else {
      throw new AssertionError("Expected a serialized String type code");
    }
    return serialized.length - (2 * Short.BYTES) - 1 - lengthBytes;
  }

  private static void checkFailureMessage(ComparisonResult result, String message) {
    assertThat(result.valuesAreEqual()).isFalse();
    assertThat(result.makeMessage()).isEqualTo(message);
  }

  @Test
  public void testParseFullyQualifiedTable() {
    TableId tableId = BigQueryUtil.parseTableId(FULLY_QUALIFIED_TABLE);
    assertThat(tableId).isEqualTo(TABLE_ID);
  }

  @Test
  public void testParseFullyQualifiedLegacyTable() {
    TableId tableId = BigQueryUtil.parseTableId("test-project:test_dataset.test_table");
    assertThat(tableId).isEqualTo(TableId.of("test-project", "test_dataset", "test_table"));
  }

  @Test
  public void testParseInvalidTable() {
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryUtil.parseTableId("test-org:test-project.table"));
  }

  @Test
  public void testParseFullyQualifiedTableWithDefaults() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            FULLY_QUALIFIED_TABLE, Optional.of("other_dataset"), Optional.of("other-project"));
    assertThat(tableId).isEqualTo(TABLE_ID);
  }

  @Test
  public void testParsePartiallyQualifiedTable() {
    TableId tableId = BigQueryUtil.parseTableId("test_dataset.test_table");
    assertThat(tableId).isEqualTo(TableId.of("test_dataset", "test_table"));
  }

  @Test
  public void testParsePartiallyQualifiedTableWithDefaults() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "test_dataset.test_table",
            Optional.of("other_dataset"),
            Optional.of("default-project"));
    assertThat(tableId).isEqualTo(TableId.of("default-project", "test_dataset", "test_table"));
  }

  @Test
  public void testParseUnqualifiedTableWithDefaults() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "test_table", Optional.of("default_dataset"), Optional.of("default-project"));
    assertThat(tableId).isEqualTo(TableId.of("default-project", "default_dataset", "test_table"));
  }

  @Test
  public void testParseFullyQualifiedPartitionedTable() {
    TableId tableId = BigQueryUtil.parseTableId(FULLY_QUALIFIED_TABLE + "$12345");
    assertThat(tableId)
        .isEqualTo(TableId.of("test.org:test-project", "test_dataset", "test_table$12345"));
  }

  @Test
  public void testParseUnqualifiedPartitionedTable() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "test_table$12345", Optional.of("default_dataset"), Optional.empty());
    assertThat(tableId).isEqualTo(TableId.of("default_dataset", "test_table$12345"));
  }

  @Test
  public void testParseTableWithDatePartition() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "test_table",
            Optional.of("default_dataset"),
            Optional.empty(),
            Optional.of("20200101"));
    assertThat(tableId).isEqualTo(TableId.of("default_dataset", "test_table$20200101"));
  }

  @Test
  public void testParseFullyQualifiedTableWithSpaces() {
    TableId tableId = BigQueryUtil.parseTableId("my-project.my_dataset.a table with spaces");
    assertThat(tableId).isEqualTo(TableId.of("my-project", "my_dataset", "a table with spaces"));
  }

  @Test
  public void testParseAmbiguousTableWithSpaces() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "orders from 2023", Optional.of("default_dataset"), Optional.of("default-project"));
    assertThat(tableId)
        .isEqualTo(TableId.of("default-project", "default_dataset", "orders from 2023"));
  }

  @Test
  public void testParseAmbiguousTableWithBackticks() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "`orders from 2023`", Optional.of("default_dataset"), Optional.of("default-project"));
    assertThat(tableId)
        .isEqualTo(TableId.of("default-project", "default_dataset", "orders from 2023"));
  }

  @Test
  public void testUnparsableTable() {
    assertThrows(IllegalArgumentException.class, () -> BigQueryUtil.parseTableId("foo:bar:baz"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_four_part() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "project.catalog.namespace.table", Optional.empty(), Optional.empty());
    assertThat(tableId).isEqualTo(TableId.of("project", "catalog.namespace", "table"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_legacyColon() {
    TableId tableId = BigQueryUtil.parseTableId("project:catalog.namespace.table");
    assertThat(tableId).isEqualTo(TableId.of("project", "catalog.namespace", "table"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_hyphenatedIdentifiers() {
    TableId tableId = BigQueryUtil.parseTableId("my-project.my-catalog.my-namespace.my-table");
    assertThat(tableId).isEqualTo(TableId.of("my-project", "my-catalog.my-namespace", "my-table"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_independent() {
    TableId tableId =
        BigQueryUtil.parseTableId(
            "table", Optional.of("catalog.namespace"), Optional.of("project"));
    assertThat(tableId).isEqualTo(TableId.of("project", "catalog.namespace", "table"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_with_org() {
    TableId tableId =
        BigQueryUtil.parseTableId("test.org:test-project.test_catalog.test_dataset.test_table");
    assertThat(tableId)
        .isEqualTo(TableId.of("test.org:test-project", "test_catalog.test_dataset", "test_table"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_with_org_and_catalog() {
    TableId tableId = BigQueryUtil.parseTableId("test.org:test-project.catalog.namespace.table");
    assertThat(tableId)
        .isEqualTo(TableId.of("test.org:test-project", "catalog.namespace", "table"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_with_org_and_legacyColon() {
    TableId tableId = BigQueryUtil.parseTableId("test.org:test-project:catalog.namespace.table");
    assertThat(tableId)
        .isEqualTo(TableId.of("test.org:test-project", "catalog.namespace", "table"));
  }

  @Test
  public void testProjectCatalogNamespaceTableNotation_illegal_nested_catalogs_failure() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryUtil.parseTableId(
                "project.catalog.nested.namespace.table", Optional.empty(), Optional.empty()));
  }

  @Test
  public void testFriendlyName() {
    String name = BigQueryUtil.friendlyTableName(TABLE_ID);
    assertThat(name).isEqualTo(FULLY_QUALIFIED_TABLE);
  }

  @Test
  public void testShortFriendlyName() {
    String name = BigQueryUtil.friendlyTableName(TableId.of("test_dataset", "test_table"));
    assertThat(name).isEqualTo("test_dataset.test_table");
  }

  @Test
  public void testConvertAndThrows() {
    final BigQueryError bigQueryError = new BigQueryError("reason", "location", "message");
    BigQueryException bigQueryException =
        assertThrows(BigQueryException.class, () -> BigQueryUtil.convertAndThrow(bigQueryError));
    assertThat(bigQueryException).hasMessageThat().isEqualTo("message");
    assertThat(bigQueryException.getError()).isEqualTo(bigQueryError);
  }

  @Test
  public void testFirstPresent() {
    assertThat(BigQueryUtil.firstPresent(Optional.empty(), Optional.of("a")))
        .isEqualTo(Optional.of("a"));
    assertThat(BigQueryUtil.firstPresent(Optional.empty(), Optional.of("a"), Optional.of("b")))
        .isEqualTo(Optional.of("a"));
    assertThat(BigQueryUtil.firstPresent(Optional.of("a"), Optional.empty()))
        .isEqualTo(Optional.of("a"));
    assertThat(BigQueryUtil.firstPresent(Optional.empty())).isEqualTo(Optional.empty());
  }

  @Test
  public void testSchemaEqualsWithFieldOrder() {
    Schema s1 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.INT64).build(),
            Field.newBuilder("bar", StandardSQLTypeName.STRING).build());
    Schema s2 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.INT64).build(),
            Field.newBuilder("bar", StandardSQLTypeName.STRING).build());

    assertThat(BigQueryUtil.schemaWritable(s1, s2, true, true)).isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s1, s2, false, true))
        .isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testSchemaWritableNoFieldOrder() {
    Schema s1 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.INT64).build(),
            Field.newBuilder("bar", StandardSQLTypeName.STRING).build());
    Schema s2 =
        Schema.of(
            Field.newBuilder("bar", StandardSQLTypeName.STRING).build(),
            Field.newBuilder("foo", StandardSQLTypeName.INT64).build());

    assertThat(BigQueryUtil.schemaWritable(s1, s2, true, true))
        .isEqualTo(ComparisonResult.differentNoDescription());
    assertThat(BigQueryUtil.schemaWritable(s1, s2, false, true))
        .isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testNullableField() {
    Field f1 = Field.newBuilder("foo", StandardSQLTypeName.INT64).build();
    Field f2 =
        Field.newBuilder("foo", StandardSQLTypeName.INT64).setMode(Field.Mode.NULLABLE).build();
    assertThat(BigQueryUtil.fieldWritable(f1, f2, true)).isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testSchemaWritableWithNulls() {
    Schema s =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.INT64).build(),
            Field.newBuilder("bar", StandardSQLTypeName.STRING).build());
    assertThat(BigQueryUtil.schemaWritable(s, null, false, true))
        .isEqualTo(ComparisonResult.differentNoDescription());
    // two nulls
    assertThat(BigQueryUtil.schemaWritable(null, null, false, true))
        .isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testFieldWritableWithNulls() {
    Field f = Field.newBuilder("foo", StandardSQLTypeName.INT64).build();
    checkFailureMessage(
        BigQueryUtil.fieldWritable(f, null, true), "Field not found in destination: foo");
    // two nulls
    assertThat(BigQueryUtil.fieldWritable(null, null, true)).isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testRequiredFieldNotFound() {
    Field f = Field.newBuilder("foo", StandardSQLTypeName.INT64).setMode(Mode.REQUIRED).build();
    checkFailureMessage(
        BigQueryUtil.fieldWritable(null, f, true), "Required field not found in source: foo");
  }

  @Test
  public void testFieldNameMismatch() {
    Field src = Field.newBuilder("foo", StandardSQLTypeName.INT64).build();
    Field dest = Field.newBuilder("bar", StandardSQLTypeName.INT64).build();
    checkFailureMessage(
        BigQueryUtil.fieldWritable(src, dest, true),
        "Wrong field name, expected source field name: bar but was: foo");
  }

  @Test
  public void testSubfieldsMismatch() {
    Field src =
        Field.of(
            "fooRecord",
            LegacySQLTypeName.RECORD,
            Field.of("subfield1", LegacySQLTypeName.STRING),
            Field.of("subfield2", LegacySQLTypeName.STRING));
    Field dest =
        Field.of(
            "fooRecord", LegacySQLTypeName.RECORD, Field.of("subfield1", LegacySQLTypeName.STRING));
    checkFailureMessage(
        BigQueryUtil.fieldWritable(src, dest, true),
        "Subfields mismatch for: fooRecord, Number of source fields: 2 is larger than number of destination fields: 1");
  }

  @Test
  public void testFieldWritable() {
    Field src =
        Field.newBuilder("foo", StandardSQLTypeName.INT64)
            .setDescription("desc1")
            .setScale(1L)
            .setPrecision(2L)
            .build();
    Field dest =
        Field.newBuilder("foo", StandardSQLTypeName.INT64).setScale(2L).setPrecision(2L).build();
    assertThat(BigQueryUtil.fieldWritable(src, dest, true)).isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testFieldWritable_notTypeWritable() {
    Field src = Field.newBuilder("foo", StandardSQLTypeName.INT64).build();
    Field dest = Field.newBuilder("foo", StandardSQLTypeName.DATE).build();
    checkFailureMessage(
        BigQueryUtil.fieldWritable(src, dest, true),
        "Incompatible type for field: foo, cannot write source type: INTEGER to destination type: DATE");
  }

  @Test
  public void testFieldWritableMaxLength() {
    Field f1 = Field.newBuilder("foo", StandardSQLTypeName.INT64).setMaxLength(1L).build();
    Field f2 = Field.newBuilder("foo", StandardSQLTypeName.INT64).setMaxLength(2L).build();
    Field f3 = Field.newBuilder("foo", StandardSQLTypeName.INT64).setMaxLength(3L).build();
    Field f4 = Field.newBuilder("foo", StandardSQLTypeName.INT64).build();
    assertThat(BigQueryUtil.fieldWritable(f1, f2, true)).isEqualTo(ComparisonResult.equal());
    checkFailureMessage(
        BigQueryUtil.fieldWritable(f3, f2, true),
        "Incompatible max length for field: foo, cannot write source field with max length: 3 to destination field with max length: 2");
    checkFailureMessage(
        BigQueryUtil.fieldWritable(f3, f4, true),
        "Incompatible max length for field: foo, cannot write source field with max length: 3 to destination field with max length: null");
    checkFailureMessage(
        BigQueryUtil.fieldWritable(f4, f2, true),
        "Incompatible max length for field: foo, cannot write source field with max length: null to destination field with max length: 2");
  }

  @Test
  public void testFieldWritableScaleAndPrecision() {
    Field p5s5 =
        Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).setPrecision(5L).setScale(5L).build();
    Field p7s3 =
        Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).setPrecision(7L).setScale(3L).build();
    Field p3s7 =
        Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).setPrecision(3L).setScale(7L).build();
    Field p3s3 =
        Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).setPrecision(3L).setScale(3L).build();
    checkFailureMessage(
        BigQueryUtil.fieldWritable(p5s5, p7s3, true),
        "Incompatible precision, scale for field: foo, cannot write source field with precision, scale: (5, 5) to destination field with precision, scale: (7, 3)");
    checkFailureMessage(
        BigQueryUtil.fieldWritable(p5s5, p3s7, true),
        "Incompatible precision, scale for field: foo, cannot write source field with precision, scale: (5, 5) to destination field with precision, scale: (3, 7)");
    checkFailureMessage(
        BigQueryUtil.fieldWritable(p5s5, p3s3, true),
        "Incompatible precision, scale for field: foo, cannot write source field with precision, scale: (5, 5) to destination field with precision, scale: (3, 3)");
    assertThat(BigQueryUtil.fieldWritable(p3s3, p5s5, true)).isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.fieldWritable(p3s3, p7s3, true)).isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.fieldWritable(p3s3, p3s7, true)).isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testSchemaWritableWithEnableModeCheckForSchemaFields() {
    Schema s1 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build());
    Schema s2 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.STRING).setMode(Mode.REQUIRED).build());
    Schema s3 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.STRING).setMode(Mode.REPEATED).build());

    assertThat(BigQueryUtil.schemaWritable(s1, s1, false, true))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s2, s2, false, true))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s3, s3, false, true))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s1, s2, false, true))
        .isEqualTo(ComparisonResult.equal());
    checkFailureMessage(
        BigQueryUtil.schemaWritable(s1, s3, false, true),
        "Incompatible mode for field: foo, cannot write source field mode: NULLABLE to destination field mode: REPEATED");
    checkFailureMessage(
        BigQueryUtil.schemaWritable(s2, s3, false, true),
        "Incompatible mode for field: foo, cannot write source field mode: REQUIRED to destination field mode: REPEATED");
    assertThat(BigQueryUtil.schemaWritable(s2, s1, false, true))
        .isEqualTo(ComparisonResult.equal());
    checkFailureMessage(
        BigQueryUtil.schemaWritable(s3, s1, false, true),
        "Incompatible mode for field: foo, cannot write source field mode: REPEATED to destination field mode: NULLABLE");
    checkFailureMessage(
        BigQueryUtil.schemaWritable(s3, s2, false, true),
        "Incompatible mode for field: foo, cannot write source field mode: REPEATED to destination field mode: REQUIRED");
  }

  @Test
  public void testSchemaWritableWithDisableNullableFieldCheck() {
    Schema s1 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build());
    Schema s2 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.STRING).setMode(Mode.REQUIRED).build());
    Schema s3 =
        Schema.of(
            Field.newBuilder("foo", StandardSQLTypeName.STRING).setMode(Mode.REPEATED).build());

    assertThat(BigQueryUtil.schemaWritable(s1, s1, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s2, s2, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s3, s3, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s1, s2, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s1, s3, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s2, s3, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s2, s1, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s3, s1, false, false))
        .isEqualTo(ComparisonResult.equal());
    assertThat(BigQueryUtil.schemaWritable(s3, s2, false, false))
        .isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testSchemaWritableWithMoreUnEqualNumberOfFields() {
    Schema s1 =
        Schema.of(
            Field.newBuilder("foo1", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build(),
            Field.newBuilder("foo2", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build());
    Schema s2 =
        Schema.of(
            Field.newBuilder("foo1", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build(),
            Field.newBuilder("foo2", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build(),
            Field.newBuilder("foo3", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build());
    Schema s3 =
        Schema.of(
            Field.newBuilder("foo1", StandardSQLTypeName.STRING).setMode(Mode.NULLABLE).build());

    assertThat(BigQueryUtil.schemaWritable(s1, s2, false, true))
        .isEqualTo(ComparisonResult.equal());
    checkFailureMessage(
        BigQueryUtil.schemaWritable(s1, s3, false, true),
        "Number of source fields: 2 is larger than number of destination fields: 1");
    assertThat(BigQueryUtil.schemaWritable(s3, s2, false, true))
        .isEqualTo(ComparisonResult.equal());
  }

  @Test
  public void testIsModeWritable() {
    assertThat(BigQueryUtil.isModeWritable(Mode.NULLABLE, Mode.NULLABLE)).isTrue();
    assertThat(BigQueryUtil.isModeWritable(Mode.NULLABLE, Mode.REQUIRED)).isTrue();
    assertThat(BigQueryUtil.isModeWritable(Mode.NULLABLE, Mode.REPEATED)).isFalse();
    assertThat(BigQueryUtil.isModeWritable(Mode.REQUIRED, Mode.NULLABLE)).isTrue();
    assertThat(BigQueryUtil.isModeWritable(Mode.REQUIRED, Mode.REQUIRED)).isTrue();
    assertThat(BigQueryUtil.isModeWritable(Mode.REQUIRED, Mode.REPEATED)).isFalse();
    assertThat(BigQueryUtil.isModeWritable(Mode.REPEATED, Mode.NULLABLE)).isFalse();
    assertThat(BigQueryUtil.isModeWritable(Mode.REPEATED, Mode.REQUIRED)).isFalse();
    assertThat(BigQueryUtil.isModeWritable(Mode.REPEATED, Mode.REPEATED)).isTrue();
  }

  @Test
  public void testCreateVerifiedInstanceNoClass() {
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryUtil.createVerifiedInstance("no.such.Class", String.class));
  }

  static final AtomicBoolean NON_ASSIGNABLE_CLINIT_RAN = new AtomicBoolean(false);
  static final AtomicBoolean NON_ALLOWLISTED_CLINIT_RAN = new AtomicBoolean(false);

  public static class NonAssignableClinitSentinel {
    static {
      NON_ASSIGNABLE_CLINIT_RAN.set(true);
    }

    public NonAssignableClinitSentinel() {}
  }

  public static class NonAllowlistedProviderClinitSentinel implements AccessTokenProvider {
    static {
      NON_ALLOWLISTED_CLINIT_RAN.set(true);
    }

    public NonAllowlistedProviderClinitSentinel() {}

    @Override
    public AccessToken getAccessToken() {
      return new AccessToken("token", null);
    }
  }

  public static class PackagePrivateConstructorProvider implements AccessTokenProvider {
    PackagePrivateConstructorProvider() {}

    @Override
    public AccessToken getAccessToken() {
      return new AccessToken("token", null);
    }
  }

  static class PackagePrivateAccessTokenProvider implements AccessTokenProvider {
    public PackagePrivateAccessTokenProvider() {}

    @Override
    public AccessToken getAccessToken() {
      return new AccessToken("token", null);
    }
  }

  public abstract static class AbstractAccessTokenProvider implements AccessTokenProvider {}

  @Test
  public void testCreateVerifiedInstanceFailedInheritance() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> BigQueryUtil.createVerifiedInstance("java.lang.String", Map.class));
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("java.lang.String does not implement java.util.Map");
  }

  @Test
  public void testCreateVerifiedInstanceDoesNotInvokeConstructorBeforeTypeCheck()
      throws IOException {
    Path tempDir = Files.createTempDirectory("bq-util-cwe470");
    File targetFile = tempDir.resolve("should-not-be-created.txt").toFile();
    try {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  BigQueryUtil.createVerifiedInstance(
                      "java.io.FileOutputStream",
                      AccessTokenProvider.class,
                      targetFile.getAbsolutePath()));
      assertThat(exception)
          .hasMessageThat()
          .isEqualTo(
              "java.io.FileOutputStream does not implement"
                  + " com.google.cloud.bigquery.connector.common.AccessTokenProvider");
      assertThat(targetFile.exists()).isFalse();
    } finally {
      targetFile.delete();
      Files.deleteIfExists(tempDir);
    }
  }

  @Test
  public void testCreateVerifiedInstanceDoesNotRunClinitForNonAssignableClass() {
    String sentinelName = BigQueryUtilTest.class.getName() + "$NonAssignableClinitSentinel";
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> BigQueryUtil.createVerifiedInstance(sentinelName, AccessTokenProvider.class));
    assertThat(exception).hasMessageThat().contains("does not implement");
    assertThat(NON_ASSIGNABLE_CLINIT_RAN.get()).isFalse();
  }

  @Test
  public void testCreateVerifiedInstanceWithAllowlistBlocksUnlistedWithoutClinit() {
    String sentinelName =
        BigQueryUtilTest.class.getName() + "$NonAllowlistedProviderClinitSentinel";
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                BigQueryUtil.createVerifiedInstance(
                    sentinelName,
                    AccessTokenProvider.class,
                    ImmutableSet.of(FileCredentialsAccessTokenProvider.class.getName())));
    assertThat(exception).hasMessageThat().contains("not permitted by the configured allowlist");
    assertThat(NON_ALLOWLISTED_CLINIT_RAN.get()).isFalse();
  }

  @Test
  public void testCreateVerifiedInstanceWithEmptyAllowlistBlocksAll() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                BigQueryUtil.createVerifiedInstance(
                    FileCredentialsAccessTokenProvider.class.getName(),
                    AccessTokenProvider.class,
                    ImmutableSet.of(),
                    "/tmp/cred.json"));
    assertThat(exception).hasMessageThat().contains("not permitted by the configured allowlist");
  }

  @Test
  public void testCreateVerifiedInstanceWithAllowlistPermitsListedClass() {
    FileCredentialsAccessTokenProvider provider =
        (FileCredentialsAccessTokenProvider)
            BigQueryUtil.createVerifiedInstance(
                FileCredentialsAccessTokenProvider.class.getName(),
                AccessTokenProvider.class,
                ImmutableSet.of(FileCredentialsAccessTokenProvider.class.getName()),
                "/tmp/cred.json");
    assertThat(provider.getCredentialsPath()).isEqualTo("/tmp/cred.json");
  }

  @Test
  public void testCreateVerifiedInstanceRejectsNonPublicAndAbstractTypes() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryUtil.createVerifiedInstance(
                PackagePrivateConstructorProvider.class.getName(), AccessTokenProvider.class));
    IllegalArgumentException nonPublicException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                BigQueryUtil.createVerifiedInstance(
                    PackagePrivateAccessTokenProvider.class.getName(), AccessTokenProvider.class));
    assertThat(nonPublicException).hasMessageThat().contains("not a public concrete class");
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryUtil.createVerifiedInstance(
                AbstractAccessTokenProvider.class.getName(), AccessTokenProvider.class));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryUtil.createVerifiedInstance(
                AccessTokenProvider.class.getName(), AccessTokenProvider.class));
  }

  @Test
  public void testCreateVerifiedInstanceRejectsInvalidClassNamesAndNullArgs() {
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryUtil.createVerifiedInstance(" java.lang.String", String.class));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryUtil.createVerifiedInstance("[Ljava.lang.String;", Object.class));
    assertThrows(
        IllegalArgumentException.class,
        () -> BigQueryUtil.createVerifiedInstance("com.example.*", AccessTokenProvider.class));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            BigQueryUtil.createVerifiedInstance(
                "java.lang.String", String.class, new Object[] {null}));
  }

  @Test
  public void testCreateVerifiedInstance() {
    List result = BigQueryUtil.createVerifiedInstance("java.util.ArrayList", List.class);
    assertThat(result).isNotNull();
    assertThat(result).isEmpty();
  }

  @Test
  public void testCreateVerifiedInstanceWithArg() {
    String result = BigQueryUtil.createVerifiedInstance("java.lang.String", String.class, "test");
    assertThat(result).isNotNull();
    assertThat(result).isEqualTo("test");
  }

  @Test
  public void testVerifySerialization() {
    int[] source = new int[] {1, 2, 3};
    int[] copy = BigQueryUtil.verifySerialization(source);
    assertThat(copy).isEqualTo(source);
  }

  @Test
  public void testVerifySerializationFail() {
    final Object notSerializable = new Object();
    assertThrows(
        IllegalArgumentException.class, () -> BigQueryUtil.verifySerialization(notSerializable));
  }

  @Test
  public void testGetStreamNames() {
    List<String> streamNames =
        BigQueryUtil.getStreamNames(
            ReadSession.newBuilder().addStreams(ReadStream.newBuilder().setName("0")).build());
    assertThat(streamNames).isEqualTo(Arrays.asList("0"));
    streamNames =
        BigQueryUtil.getStreamNames(
            ReadSession.newBuilder()
                .addStreams(ReadStream.newBuilder().setName("0"))
                .addStreams(ReadStream.newBuilder().setName("1"))
                .build());
    assertThat(streamNames).hasSize(2);
    assertThat(streamNames).containsAnyIn(Arrays.asList("0", "1"));
  }

  @Test
  public void testEmptyGetStreamNames() {
    TableReadOptions tableReadOptions = TableReadOptions.newBuilder().build();
    List<String> streamNames =
        BigQueryUtil.getStreamNames(
            ReadSession.newBuilder().setName("abc").setReadOptions(tableReadOptions).build());
    assertThat(streamNames).hasSize(0);
    streamNames = BigQueryUtil.getStreamNames(null);
    assertThat(streamNames).hasSize(0);
  }

  @Test
  public void testGetPartitionField_not_standard_table() {
    TableInfo info = TableInfo.of(TableId.of("foo", "bar"), ViewDefinition.of("Select 1 as test"));
    assertThat(BigQueryUtil.getPartitionFields(info)).isEmpty();
  }

  @Test
  public void testGetPartitionField_no_partitioning() {
    TableInfo info =
        TableInfo.of(TableId.of("foo", "bar"), StandardTableDefinition.newBuilder().build());
    assertThat(BigQueryUtil.getPartitionFields(info)).isEmpty();
  }

  @Test
  public void testGetPartitionField_time_partitioning() {
    TableInfo info =
        TableInfo.of(
            TableId.of("foo", "bar"),
            StandardTableDefinition.newBuilder()
                .setTimePartitioning(
                    TimePartitioning.newBuilder(TimePartitioning.Type.DAY).setField("test").build())
                .build());
    List<String> partitionFields = BigQueryUtil.getPartitionFields(info);
    assertThat(partitionFields).hasSize(1);
    assertThat(partitionFields).contains("test");
  }

  @Test
  public void testGetPartitionField_time_partitioning_pseudoColumn() {
    TableInfo info =
        TableInfo.of(
            TableId.of("foo", "bar"),
            StandardTableDefinition.newBuilder()
                .setTimePartitioning(
                    TimePartitioning.newBuilder(TimePartitioning.Type.HOUR).build())
                .build());
    List<String> partitionFields = BigQueryUtil.getPartitionFields(info);
    assertThat(partitionFields).hasSize(1);
    assertThat(partitionFields).contains("_PARTITIONTIME");
  }

  @Test
  public void testGetPartitionField_time_partitioning_pseudoColumn_day() {
    TableInfo info =
        TableInfo.of(
            TableId.of("foo", "bar"),
            StandardTableDefinition.newBuilder()
                .setTimePartitioning(TimePartitioning.newBuilder(TimePartitioning.Type.DAY).build())
                .build());
    List<String> partitionFields = BigQueryUtil.getPartitionFields(info);
    assertThat(partitionFields).hasSize(2);
    assertThat(partitionFields).contains("_PARTITIONTIME");
    assertThat(partitionFields).contains("_PARTITIONDATE");
  }

  @Test
  public void testGetPartitionField_range_partitioning() {
    TableInfo info =
        TableInfo.of(
            TableId.of("foo", "bar"),
            StandardTableDefinition.newBuilder()
                .setRangePartitioning(RangePartitioning.newBuilder().setField("test").build())
                .build());
    List<String> partitionFields = BigQueryUtil.getPartitionFields(info);
    assertThat(partitionFields).hasSize(1);
    assertThat(partitionFields).contains("test");
  }

  @Test
  public void testGetPartitionField_hive_partitioning() {
    TableInfo info =
        TableInfo.of(
            TableId.of("foo", "bar"),
            ExternalTableDefinition.newBuilder(
                    "gs://bucket/path",
                    Schema.of(Field.newBuilder("foo", LegacySQLTypeName.STRING).build()),
                    FormatOptions.csv())
                .setHivePartitioningOptions(
                    HivePartitioningOptions.newBuilder()
                        .setFields(Arrays.asList("f1", "f2"))
                        .build())
                .build());
    List<String> partitionFields = BigQueryUtil.getPartitionFields(info);
    assertThat(partitionFields).hasSize(2);
    assertThat(partitionFields).contains("f1");
    assertThat(partitionFields).contains("f2");
  }

  @Test
  public void testGetClusteringFields_not_standard_table() {
    TableInfo info = TableInfo.of(TableId.of("foo", "bar"), ViewDefinition.of("Select 1 as test"));
    assertThat(BigQueryUtil.getClusteringFields(info)).isEmpty();
  }

  @Test
  public void ttestGetClusteringFields_no_clustering() {
    TableInfo info =
        TableInfo.of(TableId.of("foo", "bar"), StandardTableDefinition.newBuilder().build());
    assertThat(BigQueryUtil.getClusteringFields(info)).isEmpty();
  }

  @Test
  public void testGetClusteringFields_time_partitioning() {
    TableInfo info =
        TableInfo.of(
            TableId.of("foo", "bar"),
            StandardTableDefinition.newBuilder()
                .setClustering(
                    Clustering.newBuilder().setFields(ImmutableList.of("c1", "c2")).build())
                .build());
    ImmutableList<String> clusteringFields = BigQueryUtil.getClusteringFields(info);
    assertThat(clusteringFields).hasSize(2);
    assertThat(clusteringFields).contains("c1");
    assertThat(clusteringFields).contains("c2");
  }

  @Test
  public void testFilterLengthInLimit_no_filter() {
    assertThat(BigQueryUtil.filterLengthInLimit(Optional.empty())).isTrue();
  }

  @Test
  public void testFilterLengthInLimit_small_filter() {
    assertThat(BigQueryUtil.filterLengthInLimit(Optional.of("`foo` > 5"))).isTrue();
  }

  @Test
  public void testFilterLengthInLimit_very_large_filter() {
    String tooLarge =
        IntStream.range(0, 2 + 2 << 20).mapToObj(i -> "a").collect(Collectors.joining());
    assertThat(BigQueryUtil.filterLengthInLimit(Optional.of(tooLarge))).isFalse();
  }

  @Test
  public void testGetPrecision() throws Exception {
    assertThat(
            BigQueryUtil.getPrecision(
                Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).setPrecision(5L).build()))
        .isEqualTo(5);
    assertThat(
            BigQueryUtil.getPrecision(Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).build()))
        .isEqualTo(38);
    assertThat(
            BigQueryUtil.getPrecision(
                Field.newBuilder("foo", StandardSQLTypeName.BIGNUMERIC).build()))
        .isEqualTo(76);
    assertThat(BigQueryUtil.getPrecision(Field.newBuilder("foo", StandardSQLTypeName.BOOL).build()))
        .isEqualTo(-1);
  }

  @Test
  public void testGetScale() throws Exception {
    assertThat(
            BigQueryUtil.getScale(
                Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).setScale(5L).build()))
        .isEqualTo(5);
    assertThat(BigQueryUtil.getScale(Field.newBuilder("foo", StandardSQLTypeName.NUMERIC).build()))
        .isEqualTo(9);
    assertThat(
            BigQueryUtil.getScale(Field.newBuilder("foo", StandardSQLTypeName.BIGNUMERIC).build()))
        .isEqualTo(38);
    assertThat(BigQueryUtil.getScale(Field.newBuilder("foo", StandardSQLTypeName.BOOL).build()))
        .isEqualTo(-1);
  }

  @Test
  public void testAdjustSchemaIfNeeded() {
    Schema wantedSchema =
        Schema.of(
            Field.of("numeric", LegacySQLTypeName.NUMERIC),
            Field.of(
                "record",
                LegacySQLTypeName.RECORD,
                Field.of("subfield", LegacySQLTypeName.STRING)));
    Schema existingTableSchema =
        Schema.of(
            Field.of("numeric", LegacySQLTypeName.BIGNUMERIC),
            Field.of(
                "record",
                LegacySQLTypeName.RECORD,
                Field.of("subfield", LegacySQLTypeName.STRING)));
    Schema adjustedSchema =
        BigQueryUtil.adjustSchemaIfNeeded(wantedSchema, existingTableSchema, false);
    assertThat(adjustedSchema.getFields()).hasSize(2);
    FieldList adjustedFields = adjustedSchema.getFields();
    assertThat(adjustedFields.get("numeric").getType()).isEqualTo(LegacySQLTypeName.BIGNUMERIC);
    assertThat(adjustedFields.get("record").getType()).isEqualTo(LegacySQLTypeName.RECORD);
    assertThat(adjustedFields.get("record").getSubFields()).hasSize(1);
    assertThat(adjustedFields.get("record").getSubFields().get(0).getType())
        .isEqualTo(LegacySQLTypeName.STRING);
  }

  @Test
  public void testAdjustSchemaForNewField() {
    Schema wantedSchema =
        Schema.of(
            Field.of("existing_field", LegacySQLTypeName.NUMERIC),
            Field.of("new_field", LegacySQLTypeName.STRING));
    Schema existingTableSchema =
        Schema.of(Field.of("existing_field", LegacySQLTypeName.BIGNUMERIC));
    Schema adjustedSchema =
        BigQueryUtil.adjustSchemaIfNeeded(wantedSchema, existingTableSchema, false);
    assertThat(adjustedSchema.getFields()).hasSize(2);
    FieldList adjustedFields = adjustedSchema.getFields();
    assertThat(adjustedFields.get("existing_field").getType())
        .isEqualTo(LegacySQLTypeName.BIGNUMERIC);
    assertThat(adjustedFields.get("new_field").getType()).isEqualTo(LegacySQLTypeName.STRING);
  }

  @Test
  public void testAdjustField_no_op() {
    Field field = Field.of("f", LegacySQLTypeName.BOOLEAN);
    Field existingField = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, false);
    assertThat(adjustedField.getType()).isEqualTo(LegacySQLTypeName.BIGNUMERIC);
  }

  @Test
  public void testAdjustField_numeric_to_big_numeric() {
    Field field = Field.of("numeric", LegacySQLTypeName.NUMERIC);
    Field existingField = Field.of("numeric", LegacySQLTypeName.BIGNUMERIC);
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, false);
    assertThat(adjustedField.getType()).isEqualTo(LegacySQLTypeName.BIGNUMERIC);
  }

  @Test
  public void testAdjustFieldRecursive() {
    Field field =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING));
    Field existingField =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING));
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, false);
    assertThat(adjustedField.getType()).isEqualTo(LegacySQLTypeName.RECORD);
    assertThat(adjustedField.getSubFields()).hasSize(1);
    assertThat(adjustedField.getSubFields().get(0).getType()).isEqualTo(LegacySQLTypeName.STRING);
  }

  @Test
  public void testAdjustFieldRecursive_with_bignumeric_conversion() {
    Field field =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.NUMERIC));
    Field existingField =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.BIGNUMERIC));
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, false);
    assertThat(adjustedField.getType()).isEqualTo(LegacySQLTypeName.RECORD);
    assertThat(adjustedField.getSubFields()).hasSize(1);
    assertThat(adjustedField.getSubFields().get(0).getType())
        .isEqualTo(LegacySQLTypeName.BIGNUMERIC);
  }

  @Test
  public void testAdjustField_nullExistingField() {
    Field field = Field.of("f", LegacySQLTypeName.BOOLEAN);
    Field adjustedField = BigQueryUtil.adjustField(field, null, false);
    assertThat(adjustedField.getType()).isEqualTo(LegacySQLTypeName.BOOLEAN);
  }

  @Test
  public void testAdjustField_nullExistingFieldWithRecordType() {
    Field field =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.NUMERIC));
    Field adjustedField = BigQueryUtil.adjustField(field, null, false);
    assertThat(adjustedField.getType()).isEqualTo(LegacySQLTypeName.RECORD);
  }

  @Test
  public void testPrepareQueryForLog_withNewLine() {
    assertThat(BigQueryUtil.prepareQueryForLog("SELECT a\nFROM table", 40))
        .isEqualTo("SELECT a\\nFROM table");
  }

  @Test
  public void testPrepareQueryForLog_withoutNewLine() {
    assertThat(BigQueryUtil.prepareQueryForLog("SELECT a FROM table", 40))
        .isEqualTo("SELECT a FROM table");
  }

  @Test
  public void testPrepareQueryForLog_withTruncating() {
    assertThat(BigQueryUtil.prepareQueryForLog("SELECT a FROM table", 10))
        .isEqualTo("SELECT a F\u2026");
  }

  @Test
  public void testSanitizeLabelValue() {
    // testing to lower case transformation, and character handling
    assertThat(BigQueryUtil.sanitizeLabelValue("Foo-bar*")).isEqualTo("foo-bar_");
    // testing Strings longer than 63 characters
    assertThat(
            BigQueryUtil.sanitizeLabelValue(
                "1234567890123456789012345678901234567890123456789012345678901234567890"))
        .isEqualTo("123456789012345678901234567890123456789012345678901234567890123");
  }

  @Test
  public void testIsBigLakeManagedTable_with_BigLakeManagedTable() {
    TableInfo bigLakeManagedTable =
        TableInfo.of(
            TableId.of("dataset", "biglakemanagedtable"),
            StandardTableDefinition.newBuilder()
                .setBigLakeConfiguration(
                    BigLakeConfiguration.newBuilder()
                        .setTableFormat("ICEBERG")
                        .setConnectionId("us-connection")
                        .setFileFormat("PARQUET")
                        .setStorageUri("gs://bigquery/blmt/nations.parquet")
                        .build())
                .build());

    assertTrue(BigQueryUtil.isBigLakeManagedTable(bigLakeManagedTable));
  }

  @Test
  public void testIsBigLakeManagedTable_with_BigQueryExternalTable() {
    TableInfo bigQueryExternalTable =
        TableInfo.of(
            TableId.of("dataset", "bigqueryexternaltable"),
            ExternalTableDefinition.newBuilder(
                    "gs://bigquery/nations.parquet", FormatOptions.avro())
                .build());

    assertFalse(BigQueryUtil.isBigLakeManagedTable(bigQueryExternalTable));
  }

  @Test
  public void testIsBigLakeManagedTable_with_BigQueryNativeTable() {
    TableInfo bigQueryNativeTable =
        TableInfo.of(
            TableId.of("dataset", "bigquerynativetable"),
            StandardTableDefinition.newBuilder().setLocation("us-east-1").build());

    assertFalse(BigQueryUtil.isBigLakeManagedTable(bigQueryNativeTable));
  }

  @Test
  public void testIsBigQueryNativeTable_with_BigLakeManagedTable() {
    TableInfo bigLakeManagedTable =
        TableInfo.of(
            TableId.of("dataset", "biglakemanagedtable"),
            StandardTableDefinition.newBuilder()
                .setBigLakeConfiguration(
                    BigLakeConfiguration.newBuilder()
                        .setTableFormat("ICEBERG")
                        .setConnectionId("us-connection")
                        .setFileFormat("PARQUET")
                        .setStorageUri("gs://bigquery/blmt/nations.parquet")
                        .build())
                .build());

    assertFalse(BigQueryUtil.isBigQueryNativeTable(bigLakeManagedTable));
  }

  @Test
  public void testIsBigQueryNativeTable_with_BigQueryExternalTable() {
    TableInfo bigQueryExternalTable =
        TableInfo.of(
            TableId.of("dataset", "bigqueryexternaltable"),
            ExternalTableDefinition.newBuilder(
                    "gs://bigquery/nations.parquet", FormatOptions.avro())
                .build());

    assertFalse(BigQueryUtil.isBigQueryNativeTable(bigQueryExternalTable));
  }

  @Test
  public void testIsBigQueryNativeTable_with_BigQueryNativeTable() {
    TableInfo bigQueryNativeTable =
        TableInfo.of(
            TableId.of("dataset", "bigquerynativetable"),
            StandardTableDefinition.newBuilder().setLocation("us-east-1").build());

    assertTrue(BigQueryUtil.isBigQueryNativeTable(bigQueryNativeTable));
  }

  @Test
  public void testAdjustField_nullable_allowRelaxation() {
    Field field = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    field = field.toBuilder().setMode(Mode.NULLABLE).build();
    Field existingField = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    existingField = existingField.toBuilder().setMode(Mode.REQUIRED).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, true);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.NULLABLE);
  }

  @Test
  public void testAdjustField_exisitingFieldNullable_allowRelaxation() {
    Field field = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    field = field.toBuilder().setMode(Mode.REQUIRED).build();
    Field existingField = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    existingField = existingField.toBuilder().setMode(Mode.NULLABLE).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, true);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.NULLABLE);
  }

  @Test
  public void testAdjustField_nullable_dontAllowRelaxation() {
    Field field = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    field = field.toBuilder().setMode(Mode.NULLABLE).build();
    Field existingField = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    existingField = existingField.toBuilder().setMode(Mode.REQUIRED).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, false);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.REQUIRED);
  }

  @Test
  public void testAdjustField_nullableRecord_allowRelaxation() {
    Field field =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING));
    field = field.toBuilder().setMode(Mode.NULLABLE).build();
    Field existingField =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING));
    existingField = existingField.toBuilder().setMode(Mode.REQUIRED).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, true);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.NULLABLE);
  }

  @Test
  public void testAdjustField_nullableRecord_dontAllowRelaxation() {
    Field field =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING));
    field = field.toBuilder().setMode(Mode.NULLABLE).build();
    Field existingField =
        Field.of(
            "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING));
    existingField = existingField.toBuilder().setMode(Mode.REQUIRED).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, false);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.REQUIRED);
  }

  @Test
  public void testAdjustField_repeatedRecord_allowRelaxation() {
    Field field =
        Field.newBuilder(
                "record", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING))
            .setMode(Mode.NULLABLE)
            .build();
    Field existingField = field.toBuilder().setMode(Mode.REPEATED).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, true);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.REPEATED);
  }

  @Test
  public void testAdjustField_repeatedScalar_allowRelaxation() {
    Field field = Field.newBuilder("f", LegacySQLTypeName.STRING).setMode(Mode.NULLABLE).build();
    Field existingField = field.toBuilder().setMode(Mode.REPEATED).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, true);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.REPEATED);
  }

  @Test
  public void testAdjustField_nestedRequiredRecord_allowRelaxation() {
    Field nested =
        Field.newBuilder(
                "nested", LegacySQLTypeName.RECORD, Field.of("subfield", LegacySQLTypeName.STRING))
            .setMode(Mode.NULLABLE)
            .build();
    Field field =
        Field.newBuilder("outer", LegacySQLTypeName.RECORD, nested).setMode(Mode.REPEATED).build();
    Field existingField =
        Field.newBuilder(
                "outer",
                LegacySQLTypeName.RECORD,
                nested.toBuilder().setMode(Mode.REQUIRED).build())
            .setMode(Mode.REPEATED)
            .build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, true);
    assertThat(adjustedField.getMode()).isEqualTo(Mode.REPEATED);
    assertThat(adjustedField.getSubFields().get("nested").getMode()).isEqualTo(Mode.NULLABLE);
  }

  @Test
  public void testAdjustField_numeric_to_bigNumeric() {
    Field field = Field.of("f", LegacySQLTypeName.NUMERIC);
    field = field.toBuilder().setMode(Mode.NULLABLE).build();
    Field existingField = Field.of("f", LegacySQLTypeName.BIGNUMERIC);
    existingField = existingField.toBuilder().setMode(Mode.REQUIRED).build();
    Field adjustedField = BigQueryUtil.adjustField(field, existingField, false);
    assertThat(adjustedField.getType()).isEqualTo(LegacySQLTypeName.BIGNUMERIC);
  }

  @Test
  public void testCredentialSerialization() {
    Credentials expected =
        UserCredentials.create(
            AccessToken.newBuilder()
                .setTokenValue("notarealtoken")
                .setExpirationTime(Date.from(Instant.now()))
                .build());

    Credentials credentials =
        BigQueryUtil.getCredentialsFromByteArray(BigQueryUtil.getCredentialsByteArray(expected));

    assertThat(credentials).isEqualTo(expected);
  }

  @Test
  public void testParseNamedParameters_SuccessAllTypes() {
    Map<String, String> options = new HashMap<>();
    options.put("NamedParameters.strParam", "STRING:hello world");
    options.put("NamedParameters.intParam", "INT64:1234567890");
    options.put("NamedParameters.boolPropT", "BOOL:true");
    options.put("NamedParameters.boolPropF", "BOOL:false");
    options.put("NamedParameters.boolPropCase", "BOOL:TRUE");
    options.put("NamedParameters.floatParam", "FLOAT64:123.456");
    options.put("NamedParameters.numericParam", "NUMERIC:987654321.123456789");
    options.put(
        "NamedParameters.bignumericParam",
        "BIGNUMERIC:123456789012345678901234567890.123456789123456789");
    options.put("NamedParameters.dateParam", "DATE:2023-10-27");
    options.put("NamedParameters.jsonParam", "JSON:{\"key\": \"value\", \"arr\": [1, 2]}");
    options.put("NamedParameters.geoParam", "GEOGRAPHY:POINT(1 2)");
    options.put(
        "namedparameters.caseinsensitiveprefix",
        "STRING:prefix works"); // Test prefix case insensitivity

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);

    assertThat(result.getMode()).isEqualTo(ParameterMode.NAMED);
    assertThat(result.isEmpty()).isFalse();

    assertThat(result.getNamedParameters()).isPresent();
    Map<String, QueryParameterValue> params = result.getNamedParameters().get();
    assertThat(params).hasSize(12);

    assertThat(params.get("strParam")).isEqualTo(QueryParameterValue.string("hello world"));
    assertThat(params.get("intParam")).isEqualTo(QueryParameterValue.int64(1234567890L));
    assertThat(Boolean.parseBoolean(params.get("boolPropT").getValue().toString())).isTrue();
    assertThat(Boolean.parseBoolean(params.get("boolPropF").getValue().toString())).isFalse();
    assertThat(Boolean.parseBoolean(params.get("boolPropCase").getValue().toString())).isTrue();
    assertThat(params.get("floatParam")).isEqualTo(QueryParameterValue.float64(123.456));
    assertThat(params.get("numericParam"))
        .isEqualTo(QueryParameterValue.numeric(new BigDecimal("987654321.123456789")));
    assertThat(params.get("bignumericParam"))
        .isEqualTo(
            QueryParameterValue.bigNumeric(
                new BigDecimal("123456789012345678901234567890.123456789123456789")));
    assertThat(params.get("dateParam")).isEqualTo(QueryParameterValue.date("2023-10-27"));
    assertThat(params.get("jsonParam"))
        .isEqualTo(QueryParameterValue.json("{\"key\": \"value\", \"arr\": [1, 2]}"));
    assertThat(params.get("geoParam")).isEqualTo(QueryParameterValue.geography("POINT(1 2)"));
    assertThat(params.get("caseinsensitiveprefix"))
        .isEqualTo(QueryParameterValue.string("prefix works"));
    assertThat(result.getPositionalParameters()).isEmpty();
  }

  @Test
  public void testParseNamedParameters_EmptyStringValue() {
    Map<String, String> options = Collections.singletonMap("NamedParameters.emptyStr", "STRING:");
    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);

    assertThat(result.getMode()).isEqualTo(ParameterMode.NAMED);
    assertThat(result.getNamedParameters()).isPresent();
    Map<String, QueryParameterValue> params = result.getNamedParameters().get();
    assertThat(params).hasSize(1);
    assertThat(params.get("emptyStr")).isEqualTo(QueryParameterValue.string(""));
  }

  @Test
  public void testParseNamedParameters_SpacesInValue() {
    Map<String, String> options = new HashMap<>();
    options.put("NamedParameters.withSpaces", "STRING:  leading and trailing spaces  ");
    options.put("NamedParameters.numWithSpaces", "INT64:  123  "); // Parser trims value

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);
    assertThat(result.getMode()).isEqualTo(ParameterMode.NAMED);
    assertThat(result.getNamedParameters()).isPresent();
    Map<String, QueryParameterValue> params = result.getNamedParameters().get();
    assertThat(params).hasSize(2);
    assertThat(params.get("withSpaces"))
        .isEqualTo(QueryParameterValue.string("leading and trailing spaces"));
    assertThat(params.get("numWithSpaces")).isEqualTo(QueryParameterValue.int64(123L));
  }

  @Test
  public void testParseNamedParameters_DuplicateKeysDifferentCase() {
    Map<String, String> options = new HashMap<>();
    options.put("NamedParameters.myValue", "STRING:first");
    options.put("NamedParameters.myvalue", "STRING:second"); // Different key

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);
    assertThat(result.getMode()).isEqualTo(ParameterMode.NAMED);
    assertThat(result.getNamedParameters()).isPresent();
    Map<String, QueryParameterValue> params = result.getNamedParameters().get();

    // Both keys exist as they are different strings
    assertThat(params).hasSize(2);
    assertThat(params.get("myValue")).isEqualTo(QueryParameterValue.string("first"));
    assertThat(params.get("myvalue")).isEqualTo(QueryParameterValue.string("second"));
  }

  @Test
  public void testParseNamedParameters_IdenticalKeys() {
    Map<String, String> options = new HashMap<>();
    options.put("NamedParameters.myValue", "STRING:first");
    options.put("NamedParameters.myValue", "STRING:second");

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);
    assertThat(result.getMode()).isEqualTo(ParameterMode.NAMED);
    Map<String, QueryParameterValue> params = result.getNamedParameters().get();
    assertThat(params).hasSize(1);
    assertThat(params.get("myValue")).isEqualTo(QueryParameterValue.string("second"));
  }

  @Test
  public void testParsePositionalParameters_Success() {
    Map<String, String> options = new HashMap<>();
    options.put("PositionalParameters.1", "STRING:value1");
    options.put("PositionalParameters.3", "BOOL:false"); // Intentionally out of order for input map
    options.put("positionalparameters.2", "INT64:99"); // Test prefix case insensitivity

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);

    assertThat(result.getMode()).isEqualTo(ParameterMode.POSITIONAL);
    assertThat(result.isEmpty()).isFalse();

    assertThat(result.getPositionalParameters()).isPresent();
    List<QueryParameterValue> params = result.getPositionalParameters().get();
    assertThat(params).hasSize(3); // Parser ensures correct size based on max index

    assertThat(params.get(0)).isEqualTo(QueryParameterValue.string("value1")); // Index 0 = Param 1
    assertThat(params.get(1)).isEqualTo(QueryParameterValue.int64(99L)); // Index 1 = Param 2
    assertThat(params.get(2)).isEqualTo(QueryParameterValue.bool(false)); // Index 2 = Param 3

    assertThat(result.getNamedParameters()).isEmpty();
  }

  @Test
  public void testParsePositionalParameters_SingleParameter() {
    Map<String, String> options = Collections.singletonMap("PositionalParameters.1", "FLOAT64:1.0");

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);

    assertThat(result.getMode()).isEqualTo(ParameterMode.POSITIONAL);
    assertThat(result.getPositionalParameters()).isPresent();
    List<QueryParameterValue> params = result.getPositionalParameters().get();
    assertThat(params).hasSize(1);
    assertThat(params.get(0)).isEqualTo(QueryParameterValue.float64(1.0));
  }

  @Test
  public void testParseParameters_NoParameterOptions() {
    Map<String, String> options = new HashMap<>();
    options.put("query", "SELECT * FROM table");
    options.put("table", "my_table"); // A non-parameter option

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);

    assertThat(result.getMode()).isEqualTo(ParameterMode.NONE);
    assertThat(result.isEmpty()).isTrue();

    assertThat(result.getNamedParameters()).isEmpty();
    assertThat(result.getPositionalParameters()).isEmpty();
  }

  @Test
  public void testParseParameters_EmptyOptionsMap() {
    Map<String, String> options = Collections.emptyMap();

    QueryParameterHelper result = BigQueryUtil.parseQueryParameters(options);

    assertThat(result.getMode()).isEqualTo(ParameterMode.NONE);
    assertThat(result.isEmpty()).isTrue();
    assertThat(result.getNamedParameters()).isEmpty();
    assertThat(result.getPositionalParameters()).isEmpty();
  }

  @Test
  public void testParseParameters_ErrorMixedNamedAndPositional() {
    Map<String, String> options = new HashMap<>();
    options.put("NamedParameters.name", "STRING:test");
    options.put("PositionalParameters.1", "INT64:100");

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));

    assertThat(e.getMessage()).contains("Cannot mix NamedParameters.* and PositionalParameters.*");
  }

  @Test
  public void testParseParameters_ErrorMixedPositionalAndNamed() {
    Map<String, String> options = new HashMap<>();
    options.put("PositionalParameters.1", "INT64:100");
    options.put("NamedParameters.name", "STRING:test"); // Add named after positional

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));

    assertThat(e.getMessage()).contains("Cannot mix NamedParameters.* and PositionalParameters.*");
  }

  @Test
  public void testParseParameters_ErrorNullValueString() {
    final Map<String, String> options = new HashMap<>();
    options.put("NamedParameters.nullValue", null); // Put null value allowed by HashMap

    NullPointerException e =
        assertThrows(NullPointerException.class, () -> BigQueryUtil.parseQueryParameters(options));

    assertThat(e)
        .hasMessageThat()
        .contains("Parameter value string cannot be null for identifier: nullValue");
  }

  @Test
  public void testParseParameters_ErrorInvalidFormatNoColon() {
    Map<String, String> options = Collections.singletonMap("NamedParameters.bad", "STRING value");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains(
            "Invalid parameter value format for identifier 'bad': 'STRING value'. Expected 'TYPE:value'");
  }

  @Test
  public void testParseParameters_ErrorInvalidFormatEmptyType() {
    Map<String, String> options = Collections.singletonMap("NamedParameters.bad", ":value");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains(
            "Invalid parameter value format for identifier 'bad': ':value'. Expected 'TYPE:value'");
  }

  @Test
  public void testParseParameters_ErrorUnknownType() {
    Map<String, String> options =
        Collections.singletonMap(
            "NamedParameters.bad", "INTEGER:123"); // INTEGER is not StandardSQLTypeName
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains("Unknown query parameter type: 'INTEGER' for identifier: 'bad'");
  }

  @Test
  public void testParseParameters_ErrorUnsupportedTypeArray() {
    Map<String, String> options = Collections.singletonMap("NamedParameters.arr", "ARRAY:[1, 2]");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains("Unsupported query parameter type: ARRAY for identifier: 'arr'");
  }

  @Test
  public void testParseParameters_ErrorUnsupportedTypeStruct() {
    Map<String, String> options =
        Collections.singletonMap(
            "NamedParameters.st", "STRUCT: STRUCT<a INT64>(1)"); // Format doesn't matter here
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains("Unsupported query parameter type: STRUCT for identifier: 'st'");
  }

  // --- Error Cases: Invalid Names/Indices ---

  @Test
  public void testParseNamedParameters_ErrorEmptyName() {
    Map<String, String> options = Collections.singletonMap("NamedParameters.", "STRING:test");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains("Named parameter name cannot be empty. Option key: 'NamedParameters.'");
  }

  @Test
  public void testParsePositionalParameters_ErrorEmptyIndex() {
    Map<String, String> options = Collections.singletonMap("PositionalParameters.", "STRING:test");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains(
            "Positional parameter index cannot be empty. Option key: 'PositionalParameters.'");
  }

  @Test
  public void testParsePositionalParameters_ErrorNonNumericIndex() {
    Map<String, String> options =
        Collections.singletonMap("PositionalParameters.abc", "STRING:test");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));
    assertThat(e.getMessage())
        .contains(
            "Invalid positional parameter index: 'abc' must be an integer. Option key: 'PositionalParameters.abc'");
  }

  @Test
  public void testParsePositionalParameters_ErrorZeroIndex() {
    int index = 0;
    Map<String, String> options =
        Collections.singletonMap("PositionalParameters." + index, "STRING:test");

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));

    assertThat(e.getMessage())
        .contains("Invalid positional parameter index: " + index + ". Indices must be 1-based.");
  }

  @Test
  public void testParsePositionalParameters_ErrorNegativeIndexMinusOne() {
    int index = -1;
    Map<String, String> options =
        Collections.singletonMap("PositionalParameters." + index, "STRING:test");

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> BigQueryUtil.parseQueryParameters(options));

    assertThat(e.getMessage())
        .contains("Invalid positional parameter index: " + index + ". Indices must be 1-based.");
  }

  // Removed redundant negative index test (-10) as -1 covers the logic sufficiently

  @Test
  public void testParsePositionalParameters_ErrorIndexGap() {
    final Map<String, String> options = new HashMap<>();
    options.put("PositionalParameters.1", "STRING:first");
    options.put("PositionalParameters.3", "INT64:100"); // Missing index 2

    NullPointerException e =
        assertThrows(
            NullPointerException.class, // CHANGED Expected Exception Type
            () -> BigQueryUtil.parseQueryParameters(options));

    assertThat(e.getMessage())
        .contains(
            "Missing positional parameter for index: 2. Parameters must be contiguous starting from 1.");
  }

  @Test
  public void testParsePositionalParameters_ErrorOnlyGap() {
    final Map<String, String> options = new HashMap<>();
    options.put("PositionalParameters.2", "STRING:only two"); // Missing index 1

    // Missing index 1 check throws NullPointerException
    NullPointerException e =
        assertThrows(
            NullPointerException.class, // CHANGED Expected Exception Type
            () -> BigQueryUtil.parseQueryParameters(options));

    assertThat(e.getMessage())
        .contains(
            "Missing positional parameter for index: 1. Parameters must be contiguous starting from 1.");
  }

  @Test
  public void formatTableResult_whenSchemaIsNull_returnsEmptyArray() {
    // Arrange: Mock a TableResult that returns a null schema
    TableResult mockResult = mock(TableResult.class);
    when(mockResult.getSchema()).thenReturn(null);

    // Act
    String[] actual = BigQueryUtil.formatTableResult(mockResult, /* withHeader */ false);

    // Assert: The result should be an empty array
    assertThat(actual).isEmpty();
  }

  @Test
  public void formatTableResult_whenNoRows_returnsHeaderOnly() {
    // Arrange: Mock a schema with fields but no data rows
    TableResult mockResult = mock(TableResult.class);
    // Create a real Schema instance instead of mocking it
    Schema realSchema =
        Schema.of(
            Field.of("id", LegacySQLTypeName.INTEGER), Field.of("name", LegacySQLTypeName.STRING));

    when(mockResult.getSchema()).thenReturn(realSchema);
    when(mockResult.iterateAll()).thenReturn(Collections.emptyList());

    // Act
    String[] actual = BigQueryUtil.formatTableResult(mockResult, /* withHeader */ true);

    // Assert: The result should contain only the tab-separated header
    String[] expected = {"id\tname"};
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void formatTableResult_whenSchemaIsEmpty_returnsEmptyHeader() {
    // Arrange: Mock a schema with an empty field list
    TableResult mockResult = mock(TableResult.class);
    // Create a real Schema instance with no fields
    Schema realSchema = Schema.of();

    when(mockResult.getSchema()).thenReturn(realSchema);
    when(mockResult.iterateAll()).thenReturn(Collections.emptyList());

    // Act
    String[] actual = BigQueryUtil.formatTableResult(mockResult, /* withHeader */ true);

    // Assert: The result should be an array with a single empty string for the header
    String[] expected = {""};
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void formatTableResult_whenHasRowsWithDataAndNulls_returnsFormattedTable() {
    // Arrange: Set up a full table result with multiple rows, data, and nulls.
    TableResult mockResult = mock(TableResult.class);

    // 1. Define the schema's fields and create a real Schema instance
    Field idField = Field.of("id", LegacySQLTypeName.INTEGER);
    Field nameField = Field.of("name", LegacySQLTypeName.STRING);
    Field scoreField = Field.of("score", LegacySQLTypeName.FLOAT);
    Schema realSchema = Schema.of(idField, nameField, scoreField);
    // Get FieldList from the real schema, which is needed to construct FieldValueList
    FieldList fieldList = realSchema.getFields();

    // 2. Create data rows
    // Row 1: All values present
    FieldValueList row1 =
        FieldValueList.of(
            Arrays.asList(
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1"),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Alice"),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "95.5")),
            fieldList);

    // Row 2: Contains a null value for the 'name' field
    FieldValueList row2 =
        FieldValueList.of(
            Arrays.asList(
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "2"),
                FieldValue.of(
                    FieldValue.Attribute.PRIMITIVE, null), // This will be formatted as "NULL"
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "88.0")),
            fieldList);

    // Row 3: All values present
    FieldValueList row3 =
        FieldValueList.of(
            Arrays.asList(
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "3"),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Bob"),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "72.25")),
            fieldList);

    List<FieldValueList> rows = Arrays.asList(row1, row2, row3);

    // 3. Configure the mocks
    when(mockResult.getSchema()).thenReturn(realSchema);
    when(mockResult.iterateAll()).thenReturn(rows);

    // Act
    String[] actual = BigQueryUtil.formatTableResult(mockResult, /* withHeader */ false);

    // Assert: The output should be a correctly formatted string array
    String[] expected = {
      "1\tAlice\t95.5", // Row 1
      "2\tNULL\t88.0", // Row 2 with NULL
      "3\tBob\t72.25" // Row 3
    };

    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void testGetQueryForTimePartitionedTable() {
    Schema schema =
        Schema.of(
            Field.newBuilder("id", StandardSQLTypeName.INT64).build(),
            Field.newBuilder("source", StandardSQLTypeName.STRING).build());
    StandardTableDefinition destinationDefinition =
        StandardTableDefinition.newBuilder().setSchema(schema).build();
    TimePartitioning timePartitioning =
        TimePartitioning.newBuilder(TimePartitioning.Type.DAY).setField("id").build();

    String query =
        BigQueryUtil.getQueryForTimePartitionedTable(
            "dest_table", "temp_table", destinationDefinition, timePartitioning);

    Matcher targetMatcher =
        Pattern.compile("MERGE `dest_table` AS `(__target_[a-f0-9]{32})`").matcher(query);
    assertThat(targetMatcher.find()).isTrue();
    String targetAlias = targetMatcher.group(1);

    Matcher sourceMatcher =
        Pattern.compile("USING `temp_table` AS `(__source_[a-f0-9]{32})`").matcher(query);
    assertThat(sourceMatcher.find()).isTrue();
    String sourceAlias = sourceMatcher.group(1);

    assertThat(query)
        .contains(
            String.format(
                "timestamp_trunc(`%s`.`id`, DAY) IN UNNEST(partitions_to_delete)", targetAlias));

    assertThat(query)
        .contains(
            String.format(
                "INSERT(`id`,`source`) VALUES(`%s`.`id`,`%s`.`source`)", sourceAlias, sourceAlias));
  }

  @Test
  public void testMakeSerializable_withGrpcStatusRuntimeException() {
    io.grpc.Status status = io.grpc.Status.INVALID_ARGUMENT.withDescription("Invalid rows");
    io.grpc.StatusRuntimeException grpcException = new io.grpc.StatusRuntimeException(status);

    Exception outer = new Exception("Outer message", grpcException);

    Throwable result = BigQueryUtil.makeSerializable(outer);

    assertThat(result).isNotNull();
    assertThat(result).isInstanceOf(SerializableGrpcStatusException.class);

    SerializableGrpcStatusException serializable = (SerializableGrpcStatusException) result;
    assertThat(serializable.getStatusCode()).isEqualTo(io.grpc.Status.Code.INVALID_ARGUMENT);
    assertThat(serializable.getStatusDescription()).isEqualTo("Invalid rows");
  }

  @Test
  public void testMakeSerializable_noGrpcException() {
    Exception e = new Exception("Simple error");
    Throwable result = BigQueryUtil.makeSerializable(e);
    assertThat(result).isEqualTo(e);
  }

  @Test
  public void testMakeSerializable_null() {
    assertThat(BigQueryUtil.makeSerializable(null)).isNull();
  }

  @Test
  public void testMakeSerializable_directGrpcException() {
    io.grpc.Status status = io.grpc.Status.INVALID_ARGUMENT.withDescription("Invalid rows");
    io.grpc.StatusRuntimeException grpcException = new io.grpc.StatusRuntimeException(status);
    Throwable result = BigQueryUtil.makeSerializable(grpcException);
    assertThat(result).isInstanceOf(SerializableGrpcStatusException.class);
    SerializableGrpcStatusException serializable = (SerializableGrpcStatusException) result;
    assertThat(serializable.getStatusCode()).isEqualTo(io.grpc.Status.Code.INVALID_ARGUMENT);
  }

  @Test
  public void testMakeSerializable_withStatusException() {
    io.grpc.Status status = io.grpc.Status.INVALID_ARGUMENT.withDescription("Invalid rows");
    io.grpc.StatusException grpcException = new io.grpc.StatusException(status);
    Throwable result = BigQueryUtil.makeSerializable(grpcException);
    assertThat(result).isInstanceOf(SerializableGrpcStatusException.class);
    SerializableGrpcStatusException serializable = (SerializableGrpcStatusException) result;
    assertThat(serializable.getStatusCode()).isEqualTo(io.grpc.Status.Code.INVALID_ARGUMENT);
  }

  @Test
  public void testMakeSerializable_grpcExceptionWithCause() {
    Exception rootCause = new Exception("Root cause");
    io.grpc.Status status =
        io.grpc.Status.INVALID_ARGUMENT.withDescription("Invalid rows").withCause(rootCause);
    io.grpc.StatusRuntimeException grpcException = new io.grpc.StatusRuntimeException(status);

    Throwable result = BigQueryUtil.makeSerializable(grpcException);

    assertThat(result).isInstanceOf(SerializableGrpcStatusException.class);
    assertThat(result.getCause()).isNull();

    SerializableGrpcStatusException serializable = (SerializableGrpcStatusException) result;
    assertThat(serializable.getCauseMessage()).isEqualTo(rootCause.toString());
  }

  @Test
  public void testMakeSerializable_withAppendSerializationError() {
    String statusDescription = "Errors found while processing rows";
    String writeStream = "projects/test/datasets/test/tables/test/streams/test";
    Map<Integer, String> rowErrors = new LinkedHashMap<>();
    rowErrors.put(2, "second row failed");
    rowErrors.put(0, "first row failed");
    AppendSerializationError appendSerializationError =
        new AppendSerializationError(
            io.grpc.Status.Code.INVALID_ARGUMENT.value(),
            statusDescription,
            writeStream,
            rowErrors);
    BigQueryConnectorException connectorException =
        new BigQueryConnectorException(
            "Execution Exception while retrieving AppendRowsResponse",
            new ExecutionException(appendSerializationError));

    Throwable result =
        BigQueryUtil.verifySerialization(BigQueryUtil.makeSerializable(connectorException));

    assertThat(result).isInstanceOf(SerializableGrpcStatusException.class);
    assertThat(result.getCause()).isNull();
    SerializableGrpcStatusException serializable = (SerializableGrpcStatusException) result;
    assertThat(serializable.getStatusCode()).isEqualTo(io.grpc.Status.Code.INVALID_ARGUMENT);
    assertThat(serializable.getStatusDescription()).isEqualTo(statusDescription);
    assertThat(serializable.getMessage()).contains("write stream: " + writeStream);
    assertThat(serializable.getMessage())
        .endsWith("row errors (append request indexes): {0=first row failed, 2=second row failed}");
    assertThat(serializable.toString()).contains("first row failed");
  }

  @Test
  public void testMakeSerializable_withMoreThanMaximumRowErrors() {
    List<Integer> rowIndexes = IntStream.range(0, 102).boxed().collect(Collectors.toList());
    Collections.shuffle(rowIndexes, new Random(1501L));
    Map<Integer, String> rowErrors = new LinkedHashMap<>();
    rowIndexes.forEach(index -> rowErrors.put(index, "row error " + index));
    AppendSerializationError appendSerializationError =
        new AppendSerializationError(
            io.grpc.Status.Code.INVALID_ARGUMENT.value(),
            "Errors found while processing rows",
            "projects/test/datasets/test/tables/test/streams/test",
            rowErrors);

    Throwable result =
        BigQueryUtil.verifySerialization(BigQueryUtil.makeSerializable(appendSerializationError));

    String expectedRowErrors =
        IntStream.range(0, 100)
            .mapToObj(index -> index + "=row error " + index)
            .collect(Collectors.joining(", ", "{", "}"));
    assertThat(result.getMessage())
        .endsWith(
            "row errors (append request indexes): "
                + expectedRowErrors
                + " [2 additional row errors omitted]");
    assertThat(result.getMessage()).doesNotContain("100=row error 100");
    assertThat(result.getMessage()).doesNotContain("101=row error 101");
  }

  @Test
  public void testMakeSerializable_withOversizedRowErrorMessage() throws IOException {
    Map<Integer, String> rowErrors = new LinkedHashMap<>();
    rowErrors.put(0, Strings.repeat("\uD83D\uDE80", 20 * 1024));
    rowErrors.put(1, "second row failed");
    AppendSerializationError appendSerializationError =
        new AppendSerializationError(
            io.grpc.Status.Code.INVALID_ARGUMENT.value(),
            "Errors found while processing rows",
            "projects/test/datasets/test/tables/test/streams/test",
            rowErrors);

    Throwable result =
        BigQueryUtil.verifySerialization(BigQueryUtil.makeSerializable(appendSerializationError));

    String rowErrorsPrefix = "row errors (append request indexes): ";
    String message = result.getMessage();
    String rowErrorsSection = message.substring(message.indexOf(rowErrorsPrefix));
    int serializedPayloadSize = serializedStringPayloadSize(rowErrorsSection);
    assertThat(serializedPayloadSize).isAtLeast(63 * 1024);
    assertThat(serializedPayloadSize).isAtMost(64 * 1024);
    assertThat(rowErrorsSection).startsWith(rowErrorsPrefix + "{0=");
    assertThat(rowErrorsSection)
        .endsWith("} [row error text truncated] [1 additional row error omitted]");
    assertThat(rowErrorsSection).doesNotContain("1=second row failed");
    assertThat(Character.isLowSurrogate(rowErrorsSection.charAt(rowErrorsSection.indexOf('}') - 1)))
        .isTrue();
  }

  @Test
  public void testMakeSerializable_withAppendSerializationErrorWithoutRowErrors() {
    String statusDescription = "Errors found while processing rows";
    List<Map<Integer, String>> noRowErrors =
        Arrays.asList(null, Collections.<Integer, String>emptyMap());
    for (Map<Integer, String> rowErrors : noRowErrors) {
      AppendSerializationError appendSerializationError =
          new AppendSerializationError(
              io.grpc.Status.Code.INVALID_ARGUMENT.value(),
              statusDescription,
              "projects/test/datasets/test/tables/test/streams/test",
              rowErrors);

      Throwable result =
          BigQueryUtil.verifySerialization(BigQueryUtil.makeSerializable(appendSerializationError));

      assertThat(result).isInstanceOf(SerializableGrpcStatusException.class);
      assertThat(result.getMessage())
          .contains("write stream: " + appendSerializationError.getStreamName());
      assertThat(result.getMessage()).endsWith("row errors (append request indexes): {}");
    }
  }

  @Test
  public void testSelectMinimalColumnForEmptyProjection() {
    assertThat(BigQueryUtil.selectMinimalColumnForEmptyProjection(null)).isEmpty();
    assertThat(
            BigQueryUtil.selectMinimalColumnForEmptyProjection(
                TableInfo.of(
                    TableId.of("p", "d", "t"), StandardTableDefinition.newBuilder().build())))
        .isEmpty();

    // Prefers small fixed-size scalar over string/struct/array and skips policy-tagged or dotted
    // columns.
    Field policyTaggedBool =
        Field.newBuilder("restricted_flag", LegacySQLTypeName.BOOLEAN)
            .setPolicyTags(PolicyTags.newBuilder().setNames(ImmutableList.of("tag1")).build())
            .build();
    Field dottedInt = Field.of("dotted.col", LegacySQLTypeName.INTEGER);
    Field repeatedInt =
        Field.newBuilder("arr", LegacySQLTypeName.INTEGER).setMode(Mode.REPEATED).build();
    Field recordField =
        Field.of("rec", LegacySQLTypeName.RECORD, Field.of("sub", LegacySQLTypeName.INTEGER));
    Field stringCol = Field.of("payload", LegacySQLTypeName.STRING);
    Field intCol = Field.of("id", LegacySQLTypeName.INTEGER);

    TableInfo mixedTable =
        TableInfo.of(
            TableId.of("p", "d", "t"),
            StandardTableDefinition.of(
                Schema.of(
                    policyTaggedBool, dottedInt, repeatedInt, recordField, stringCol, intCol)));
    assertThat(BigQueryUtil.selectMinimalColumnForEmptyProjection(mixedTable))
        .containsExactly("id");

    // Falls back to non-repeated non-fixed scalar when no fixed-size scalar is available.
    TableInfo stringOnlyTable =
        TableInfo.of(
            TableId.of("p", "d", "t"),
            StandardTableDefinition.of(Schema.of(policyTaggedBool, repeatedInt, stringCol)));
    assertThat(BigQueryUtil.selectMinimalColumnForEmptyProjection(stringOnlyTable))
        .containsExactly("payload");

    // Falls back to repeated/record column when no non-repeated scalar is available.
    TableInfo repeatedOnlyTable =
        TableInfo.of(
            TableId.of("p", "d", "t"),
            StandardTableDefinition.of(Schema.of(policyTaggedBool, repeatedInt)));
    assertThat(BigQueryUtil.selectMinimalColumnForEmptyProjection(repeatedOnlyTable))
        .containsExactly("arr");

    // Returns empty when every column has policy tags or dotted names.
    TableInfo restrictedOnlyTable =
        TableInfo.of(
            TableId.of("p", "d", "t"),
            StandardTableDefinition.of(Schema.of(policyTaggedBool, dottedInt)));
    assertThat(BigQueryUtil.selectMinimalColumnForEmptyProjection(restrictedOnlyTable)).isEmpty();

    // Skips RECORD columns that contain a policy-tagged sub-field.
    Field restrictedRecord = Field.of("restricted_rec", LegacySQLTypeName.RECORD, policyTaggedBool);
    TableInfo recordsTable =
        TableInfo.of(
            TableId.of("p", "d", "t"),
            StandardTableDefinition.of(Schema.of(restrictedRecord, recordField)));
    assertThat(BigQueryUtil.selectMinimalColumnForEmptyProjection(recordsTable))
        .containsExactly("rec");

    TableInfo onlyRestrictedRecordsTable =
        TableInfo.of(
            TableId.of("p", "d", "t"), StandardTableDefinition.of(Schema.of(restrictedRecord)));
    assertThat(BigQueryUtil.selectMinimalColumnForEmptyProjection(onlyRestrictedRecordsTable))
        .isEmpty();
  }
}
