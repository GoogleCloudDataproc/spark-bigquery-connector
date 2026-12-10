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
package com.google.cloud.spark.bigquery;

import static com.google.cloud.spark.bigquery.SchemaConverters.*;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.Field.Mode;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.spark.ml.linalg.SQLDataTypes;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection;
import org.apache.spark.sql.catalyst.util.ArrayData;
import org.apache.spark.sql.catalyst.util.MapData;
import org.apache.spark.sql.types.*;
import org.junit.Test;

public class SchemaConverterTest {

  // Numeric is a fixed precision Decimal Type with 38 digits of precision and 9 digits of scale.
  // See https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types#numeric-type
  private static final int BQ_NUMERIC_PRECISION = 38;
  private static final int BQ_NUMERIC_SCALE = 9;
  private static final int BQ_BIGNUMERIC_SCALE = 38;
  private static final DecimalType NUMERIC_SPARK_TYPE =
      DataTypes.createDecimalType(BQ_NUMERIC_PRECISION, BQ_NUMERIC_SCALE);
  private static final DecimalType BIGNUMERIC_SPARK_TYPE =
      DataTypes.createDecimalType(BQ_NUMERIC_PRECISION, BQ_BIGNUMERIC_SCALE);
  // The maximum nesting depth of a BigQuery RECORD:
  private static final int MAX_BIGQUERY_NESTED_DEPTH = 15;

  private static final SchemaConvertersConfiguration SCHEMA_CONVERTERS_CONFIGURATION =
      SchemaConvertersConfiguration.from(new SparkBigQueryConfig());

  /*
  BigQuery -> Spark tests, translated from SchemaConvertersSuite.scala
   */
  @Test
  public void testEmptySchemaBigQueryToSparkConversion() throws Exception {
    Schema bqSchema = Schema.of();
    StructType expected = new StructType();
    StructType result = SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION).toSpark(bqSchema);
    assertThat(result).isEqualTo(expected);
  }

  @Test
  public void testSingleFieldSchemaBigQueryToSparkConversion() throws Exception {
    Schema bqSchema = Schema.of(Field.of("foo", LegacySQLTypeName.STRING));
    StructType expected =
        new StructType().add(new StructField("foo", DataTypes.StringType, true, Metadata.empty()));
    StructType result = SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION).toSpark(bqSchema);
    assertThat(result).isEqualTo(expected);
  }

  @Test
  public void testFullFieldSchemaBigQueryToSparkConversion() throws Exception {
    Schema bqSchema = BIG_BIGQUERY_SCHEMA2;

    StructType expected = BIG_SPARK_SCHEMA2;

    StructType result = SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION).toSpark(bqSchema);
    assertThat(result).isEqualTo(expected);
  }

  @Test
  public void testFieldHasDescriptionBigQueryToSpark() throws Exception {
    Schema bqSchema =
        Schema.of(
            Field.newBuilder("name", LegacySQLTypeName.STRING)
                .setDescription("foo")
                .setMode(Field.Mode.NULLABLE)
                .build());
    StructType expected =
        new StructType()
            .add(
                new StructField(
                    "name",
                    DataTypes.StringType,
                    true,
                    new MetadataBuilder()
                        .putString("description", "foo")
                        .putString("comment", "foo")
                        .build()));

    StructType result = SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION).toSpark(bqSchema);
    assertThat(result).isEqualTo(expected);
  }

  @Test
  public void testGetSchemaWithPseudoColumns() throws Exception {
    Schema result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .getSchemaWithPseudoColumns(buildTableInfo(BIG_BIGQUERY_SCHEMA2, null));
    assertThat(result).isEqualTo(BIG_BIGQUERY_SCHEMA2);

    result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .getSchemaWithPseudoColumns(
                buildTableInfo(
                    BIG_BIGQUERY_SCHEMA2,
                    TimePartitioning.newBuilder(TimePartitioning.Type.DAY)
                        .setField("foo")
                        .build()));
    assertThat(result).isEqualTo(BIG_BIGQUERY_SCHEMA2);

    result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .getSchemaWithPseudoColumns(
                buildTableInfo(
                    BIG_BIGQUERY_SCHEMA2, TimePartitioning.of(TimePartitioning.Type.DAY)));
    assertThat(result).isEqualTo(BIG_BIGQUERY_SCHEMA2_WITH_PSEUDO_COLUMNS);
  }

  @Test
  public void testGetSchemaWithPseudoColumnsOfNoneDailyPartitioning() throws Exception {
    Schema result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .getSchemaWithPseudoColumns(
                buildTableInfo(
                    BIG_BIGQUERY_SCHEMA2, TimePartitioning.of(TimePartitioning.Type.HOUR)));
    Schema bigSchema2withJustPartitionTimePseudoColumn =
        Schema.of(
            BIG_BIGQUERY_SCHEMA2_WITH_PSEUDO_COLUMNS.getFields().stream()
                .filter(field -> !field.getName().equals("_PARTITIONDATE"))
                .toArray(Field[]::new));
    assertThat(result).isEqualTo(bigSchema2withJustPartitionTimePseudoColumn);
  }

  public TableInfo buildTableInfo(Schema schema, TimePartitioning timePartitioning) {
    return TableInfo.of(
        TableId.of("project", "dataset", "table"),
        StandardTableDefinition.newBuilder()
            .setSchema(schema)
            .setTimePartitioning(timePartitioning)
            .build());
  }

  /*
  Spark -> BigQuery conversion tests:
   */
  @Test
  public void testSparkToBQSchema() throws Exception {
    StructType schema = BIG_SPARK_SCHEMA;
    Schema expected = BIG_BIGQUERY_SCHEMA;

    Schema converted =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION).toBigQuerySchema(schema);

    for (int i = 0; i < expected.getFields().size(); i++) {
      if (i == 8) continue; // FIXME: delete this line when Timestamp conversion can be restored.
      assertThat(converted.getFields().get(i)).isEqualTo(expected.getFields().get(i));
    }
  }

  @Test
  public void testDecimalTypeConversionFromSparkToBigQuery() throws Exception {
    VerifyDecimalConversion(10, 0, LegacySQLTypeName.NUMERIC);
    VerifyDecimalConversion(20, 9, LegacySQLTypeName.NUMERIC);
    VerifyDecimalConversion(38, 9, LegacySQLTypeName.NUMERIC);
    VerifyDecimalConversion(38, 4, LegacySQLTypeName.BIGNUMERIC);
    VerifyDecimalConversion(38, 10, LegacySQLTypeName.BIGNUMERIC);
    VerifyDecimalConversion(20, 15, LegacySQLTypeName.BIGNUMERIC);
    VerifyDecimalConversion(38, 38, LegacySQLTypeName.BIGNUMERIC);
  }

  private void VerifyDecimalConversion(int precision, int scale, LegacySQLTypeName expectedType) {
    Field field =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .createBigQueryColumn(
                simpleStructField("foo", DataTypes.createDecimalType(precision, scale)), 1);
    assertThat(field.getType()).isEqualTo(expectedType);
    assertThat(field.getPrecision()).isEqualTo(precision);
    assertThat(field.getScale()).isEqualTo(scale);
  }

  private Field getKeyValueRepeatedField() {
    return Field.newBuilder(
            "foo",
            LegacySQLTypeName.RECORD,
            Field.newBuilder("key", LegacySQLTypeName.INTEGER).setMode(Mode.REQUIRED).build(),
            Field.of("value", LegacySQLTypeName.STRING))
        .setMode(Mode.REPEATED)
        .build();
  }

  @Test
  public void testFailureOnTooWideBigNumericConversion() throws Exception {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
              .convert(
                  Field.newBuilder("foo", LegacySQLTypeName.BIGNUMERIC)
                      .setPrecision(60L)
                      .setScale(30L)
                      .build());
        });
  }

  @Test
  public void testTimeTypesConversions() throws Exception {
    // FIXME: restore this check when the Vortex team adds microsecond precision, and Timestamp
    // conversion can be fixed.
    // assertThat(toBigQueryType(DataTypes.TimestampType)).isEqualTo(LegacySQLTypeName.TIMESTAMP);
    assertThat(
            SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
                .toBigQueryType(DataTypes.DateType, Metadata.empty()))
        .isEqualTo(LegacySQLTypeName.DATE);
  }

  @Test
  public void testDescriptionConversion() throws Exception {
    String description = "I love bananas";
    Field result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .createBigQueryColumn(
                new StructField(
                    "Field",
                    DataTypes.IntegerType,
                    true,
                    new MetadataBuilder().putString("description", description).build()),
                0);

    assertThat(result.getDescription()).isEqualTo(description);
  }

  @Test
  public void testDescriptionConversionForSparkML() throws Exception {
    String description = "I love bananas";
    Field result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .createBigQueryColumn(
                new StructField(
                    "Field",
                    SQLDataTypes.MatrixType(),
                    true,
                    new MetadataBuilder().putString("description", description).build()),
                0);

    assertThat(result.getDescription())
        .isEqualTo(description + " " + SupportedCustomDataType.SPARK_ML_MATRIX.getTypeMarker());
  }

  @Test
  public void testSparkMLConversionNoDescription() throws Exception {
    Field result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .createBigQueryColumn(
                new StructField("Field", SQLDataTypes.MatrixType(), true, Metadata.empty()), 0);

    assertThat(result.getDescription())
        .isEqualTo(SupportedCustomDataType.SPARK_ML_MATRIX.getTypeMarker());
  }

  @Test
  public void testNoDescriptionConversion() throws Exception {
    Field result =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .createBigQueryColumn(
                new StructField("Field", DataTypes.IntegerType, true, Metadata.empty()), 0);

    assertThat(result.getDescription()).isNull();
  }

  @Test
  public void testCommentConversion() throws Exception {
    StructField field =
        StructField.apply(
            "foo",
            DataTypes.StringType,
            true,
            new MetadataBuilder().putString("comment", "bar").build());
    Optional<String> convertedComment =
        SchemaConverters.getDescriptionOrCommentOfField(field, Optional.empty());
    assertThat(convertedComment).isEqualTo(Optional.of("bar"));
  }

  @Test
  public void testMaximumNestingDepthError() throws Exception {
    StructType inner = new StructType();
    StructType superRecursiveSchema = inner;
    for (int i = 0; i < MAX_BIGQUERY_NESTED_DEPTH + 1; i++) {
      StructType outer =
          new StructType()
              .add(new StructField("struct" + i, superRecursiveSchema, true, Metadata.empty()));
      superRecursiveSchema = outer;
    }

    try {
      SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
          .createBigQueryColumn(superRecursiveSchema.fields()[0], 0);
      fail("Did not detect super-recursive schema of depth = 16.");
    } catch (IllegalArgumentException e) {
    }
  }

  @Test
  public void testGetCustomDataType() {
    Field.Builder field =
        Field.newBuilder(
            "test", LegacySQLTypeName.RECORD, Field.of("sub", LegacySQLTypeName.INTEGER));
    // no description
    SchemaConverters sc = from(SCHEMA_CONVERTERS_CONFIGURATION);
    assertThat(sc.getCustomDataType(field.build()).isPresent()).isFalse();
    // empty marker
    assertThat(sc.getCustomDataType(field.setDescription("foo").build()).isPresent()).isFalse();
    // only marker
    assertThat(sc.getCustomDataType(field.setDescription("{spark.type=vector}").build()))
        .isEqualTo(Optional.of(SQLDataTypes.VectorType()));
    // description and marker
    assertThat(sc.getCustomDataType(field.setDescription("foo {spark.type=matrix}").build()))
        .isEqualTo(Optional.of(SQLDataTypes.MatrixType()));
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_not_repeated() {
    Optional<StructField> field =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .convertMap(
                Field.newBuilder("foo", LegacySQLTypeName.INTEGER).setMode(Mode.REQUIRED).build(),
                Metadata.empty());
    assertThat(field).isEqualTo(Optional.empty());
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_not_record() {
    Optional<StructField> field =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .convertMap(
                Field.newBuilder("foo", LegacySQLTypeName.INTEGER).setMode(Mode.REPEATED).build(),
                Metadata.empty());
    assertThat(field).isEqualTo(Optional.empty());
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_wrong_record_size() {
    Optional<StructField> field =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .convertMap(
                Field.newBuilder(
                        "foo", LegacySQLTypeName.RECORD, Field.of("foo", LegacySQLTypeName.INTEGER))
                    .setMode(Mode.REPEATED)
                    .build(),
                Metadata.empty());
    assertThat(field).isEqualTo(Optional.empty());
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_wrong_record_fields() {
    Optional<StructField> field =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .convertMap(
                Field.newBuilder(
                        "foo",
                        LegacySQLTypeName.RECORD,
                        Field.of("foo", LegacySQLTypeName.INTEGER),
                        Field.of("bar", LegacySQLTypeName.INTEGER))
                    .setMode(Mode.REPEATED)
                    .build(),
                Metadata.empty());
    assertThat(field).isEqualTo(Optional.empty());
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_afterJavaSerialization() throws Exception {
    // DataSource V1 reads compute the Spark schema on the executors, from a deserialized copy of
    // the BigQuery schema.
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(getKeyValueRepeatedField());
    }
    Field deserialized;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      deserialized = (Field) in.readObject();
    }
    Optional<StructField> fieldOpt =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .convertMap(deserialized, Metadata.empty());
    assertThat(fieldOpt.isPresent()).isTrue();
    assertThat(fieldOpt.get().dataType())
        .isEqualTo(DataTypes.createMapType(DataTypes.LongType, DataTypes.StringType));
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_with_actual_map() {
    Optional<StructField> fieldOpt =
        SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION)
            .convertMap(getKeyValueRepeatedField(), Metadata.empty());
    MapType longToStringMapType = DataTypes.createMapType(DataTypes.LongType, DataTypes.StringType);
    assertThat(fieldOpt.isPresent()).isTrue();
    StructField field = fieldOpt.get();
    assertThat(field.dataType()).isEqualTo(longToStringMapType);
    assertThat(field.name()).isEqualTo("foo");
  }

  @Test
  public void testConvertSparkMapToBigQueryMap_nested() {
    MapType sparkNestedMapType =
        DataTypes.createMapType(
            DataTypes.IntegerType, new StructType().add("v", DataTypes.IntegerType, false), true);
    Field bigQueryType =
        SchemaConverters.from(SchemaConvertersConfiguration.of(false))
            .createBigQueryColumn(simpleStructField("nestedMap", sparkNestedMapType), 2);
    assertThat(bigQueryType.getType()).isEqualTo(LegacySQLTypeName.RECORD);
    FieldList subFields = bigQueryType.getSubFields();
    assertThat(subFields.size()).isEqualTo(2);
    assertThat(subFields.get(0))
        .isEqualTo(
            Field.newBuilder("key", LegacySQLTypeName.INTEGER).setMode(Mode.REQUIRED).build());
    assertThat(subFields.get(1))
        .isEqualTo(
            Field.newBuilder(
                    "value",
                    LegacySQLTypeName.RECORD,
                    FieldList.of(
                        Field.newBuilder("v", LegacySQLTypeName.INTEGER)
                            .setMode(Mode.REQUIRED)
                            .build()))
                .setMode(Mode.NULLABLE)
                .build());
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_nested() {
    Field bigQueryNestedMapField =
        Field.newBuilder(
                "map_complex",
                LegacySQLTypeName.RECORD,
                FieldList.of(
                    Field.newBuilder("key", LegacySQLTypeName.STRING)
                        .setMode(Mode.REQUIRED)
                        .build(),
                    Field.newBuilder(
                            "value",
                            LegacySQLTypeName.RECORD,
                            FieldList.of(
                                Field.newBuilder("v", LegacySQLTypeName.INTEGER)
                                    .setMode(Mode.REQUIRED)
                                    .build()))
                        .setMode(Mode.NULLABLE)
                        .build()))
            .setMode(Field.Mode.REPEATED)
            .build();
    Optional<StructField> sparkField =
        SchemaConverters.from(SchemaConvertersConfiguration.of(true))
            .convertMap(bigQueryNestedMapField, Metadata.empty());
    assertThat(sparkField.isPresent()).isTrue();
    StructField sparkMap = sparkField.get();
    MapType sparkNestedMapType =
        DataTypes.createMapType(
            DataTypes.StringType, new StructType().add("v", DataTypes.LongType, false), true);
    assertThat(sparkMap.dataType()).isEqualTo(sparkNestedMapType);
  }

  @Test
  public void testConvertBigQueryMapToSparkMap_mapTypeConversionDisabled() {
    Optional<StructField> fieldOpt =
        SchemaConverters.from(SchemaConvertersConfiguration.of(false))
            .convertMap(getKeyValueRepeatedField(), Metadata.empty());
    assertThat(fieldOpt.isPresent()).isFalse();
  }

  @Test
  public void testConvertBigQueryToSparkArray_mapTypeConversionDisabled() {
    StructField field =
        SchemaConverters.from(SchemaConvertersConfiguration.of(false))
            .convert(getKeyValueRepeatedField());
    StructType elementType =
        new StructType()
            .add("key", DataTypes.LongType, false)
            .add("value", DataTypes.StringType, true);
    ArrayType arrayType = new ArrayType(elementType, true);
    assertThat(field.dataType()).isEqualTo(arrayType);
    assertThat(field.name()).isEqualTo("foo");
  }

  @Test
  public void testCreateDecimalTypeFromNumericField() throws Exception {
    // new builder instance is needed for each test
    assertDecimal(numeric(), 38, 9);
    assertDecimal(numeric().setPrecision(20L), 20, 0);
    assertDecimal(numeric().setPrecision(30L), 30, 1);
    assertDecimal(numeric().setScale(5L), 34, 5);
    assertDecimal(numeric().setPrecision(20L).setScale(5L), 20, 5);
  }

  @Test
  public void testCreateDecimalTypeFromCustomBigNumericField() throws Exception {
    Field customBigNumeric = Field.newBuilder("foo", LegacySQLTypeName.BIGNUMERIC).build();
    StructField field =
        SchemaConverters.from(SchemaConvertersConfiguration.of(false, 38, 10))
            .convert(customBigNumeric);
    assertThat(field.dataType()).isEqualTo(DataTypes.createDecimalType(38, 10));
  }

  @Test
  public void testCreateDecimalTypeFromCustomBigNumericField_wide() throws Exception {
    Field customBigNumeric = Field.newBuilder("foo", LegacySQLTypeName.BIGNUMERIC).build();
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          SchemaConverters.from(SchemaConvertersConfiguration.of(false, 40, 10))
              .convert(customBigNumeric);
        });
  }

  private Field.Builder numeric() {
    return Field.newBuilder("foo", LegacySQLTypeName.NUMERIC);
  }

  private void assertDecimal(Field.Builder numeric, int expectedPrecision, int expectedScale) {
    DecimalType decimalType =
        SchemaConverters.createDecimalTypeFromNumericField(
            numeric.build(),
            LegacySQLTypeName.NUMERIC,
            BigQueryUtil.DEFAULT_NUMERIC_PRECISION,
            BigQueryUtil.DEFAULT_NUMERIC_SCALE);
    assertThat(decimalType.precision()).isEqualTo(expectedPrecision);
    assertThat(decimalType.scale()).isEqualTo(expectedScale);
  }

  public final StructType MY_STRUCT =
      DataTypes.createStructType(
          new StructField[] {
            new StructField("Number", DataTypes.IntegerType, true, Metadata.empty()),
            new StructField("String", DataTypes.StringType, true, Metadata.empty())
          });

  public final StructField SPARK_INTEGER_FIELD =
      new StructField("Number", DataTypes.IntegerType, true, Metadata.empty());
  public final StructField SPARK_STRING_FIELD =
      new StructField("String", DataTypes.StringType, false, Metadata.empty());
  public final StructField SPARK_NESTED_STRUCT_FIELD =
      new StructField("Struct", MY_STRUCT, true, Metadata.empty());
  public final StructField SPARK_ARRAY_FIELD =
      new StructField(
          "Array", DataTypes.createArrayType(DataTypes.IntegerType), true, Metadata.empty());
  public final StructField SPARK_DOUBLE_FIELD =
      new StructField("Float", DataTypes.DoubleType, true, Metadata.empty());
  public final StructField SPARK_BOOLEAN_FIELD =
      new StructField("Boolean", DataTypes.BooleanType, true, Metadata.empty());
  public final StructField SPARK_BINARY_FIELD =
      new StructField("Binary", DataTypes.BinaryType, true, Metadata.empty());
  public final StructField SPARK_DATE_FIELD =
      new StructField("Date", DataTypes.DateType, true, Metadata.empty());
  public final StructField SPARK_TIMESTAMP_FIELD =
      new StructField("TimeStamp", DataTypes.TimestampType, true, Metadata.empty());
  public final StructField SPARK_MAP_FIELD =
      new StructField(
          "map_f",
          DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType),
          false,
          Metadata.empty());
  public final StructField SPARK_JSON_FIELD =
      new StructField(
          "json_f", DataTypes.StringType, true, Metadata.fromJson("{\"sqlType\":\"JSON\"}"));

  public final StructType BIG_SPARK_SCHEMA =
      new StructType()
          .add(SPARK_INTEGER_FIELD)
          .add(SPARK_STRING_FIELD)
          .add(SPARK_ARRAY_FIELD)
          .add(SPARK_NESTED_STRUCT_FIELD)
          .add(SPARK_DOUBLE_FIELD)
          .add(SPARK_BOOLEAN_FIELD)
          .add(SPARK_BINARY_FIELD)
          .add(SPARK_DATE_FIELD)
          .add(SPARK_TIMESTAMP_FIELD)
          .add(SPARK_JSON_FIELD)
          .add(SPARK_MAP_FIELD);

  public final Field BIGQUERY_INTEGER_FIELD =
      Field.newBuilder("Number", LegacySQLTypeName.INTEGER, (FieldList) null)
          .setMode(Field.Mode.NULLABLE)
          .build();
  public final Field BIGQUERY_STRING_FIELD =
      Field.newBuilder("String", LegacySQLTypeName.STRING, (FieldList) null)
          .setMode(Field.Mode.REQUIRED)
          .build();
  public final Field BIGQUERY_NESTED_STRUCT_FIELD =
      Field.newBuilder(
              "Struct",
              LegacySQLTypeName.RECORD,
              Field.newBuilder("Number", LegacySQLTypeName.INTEGER, (FieldList) null)
                  .setMode(Field.Mode.NULLABLE)
                  .build(),
              Field.newBuilder("String", LegacySQLTypeName.STRING, (FieldList) null)
                  .setMode(Field.Mode.NULLABLE)
                  .build())
          .setMode(Field.Mode.NULLABLE)
          .build();
  public final Field BIGQUERY_ARRAY_FIELD =
      Field.newBuilder("Array", LegacySQLTypeName.INTEGER, (FieldList) null)
          .setMode(Field.Mode.REPEATED)
          .build();
  public final Field BIGQUERY_FLOAT_FIELD =
      Field.newBuilder("Float", LegacySQLTypeName.FLOAT, (FieldList) null)
          .setMode(Field.Mode.NULLABLE)
          .build();
  public final Field BIGQUERY_BOOLEAN_FIELD =
      Field.newBuilder("Boolean", LegacySQLTypeName.BOOLEAN, (FieldList) null)
          .setMode(Field.Mode.NULLABLE)
          .build();
  public final Field BIGQUERY_BYTES_FIELD =
      Field.newBuilder("Binary", LegacySQLTypeName.BYTES, (FieldList) null)
          .setMode(Field.Mode.NULLABLE)
          .build();
  public final Field BIGQUERY_DATE_FIELD =
      Field.newBuilder("Date", LegacySQLTypeName.DATE, (FieldList) null)
          .setMode(Field.Mode.NULLABLE)
          .build();
  public final Field BIGQUERY_TIMESTAMP_FIELD =
      Field.newBuilder("TimeStamp", LegacySQLTypeName.TIMESTAMP, (FieldList) null)
          .setMode(Field.Mode.NULLABLE)
          .build();
  public final Field BIGQUERY_JSON_FIELD =
      Field.newBuilder("json_f", LegacySQLTypeName.JSON, (FieldList) null)
          .setMode(Field.Mode.NULLABLE)
          .build();

  public final Field BIGQUERY_MAP_FIELD =
      Field.newBuilder(
              "map_f",
              LegacySQLTypeName.RECORD,
              FieldList.of(
                  Field.newBuilder("key", LegacySQLTypeName.STRING).setMode(Mode.REQUIRED).build(),
                  Field.newBuilder("value", LegacySQLTypeName.INTEGER)
                      .setMode(Mode.NULLABLE)
                      .build()))
          .setMode(Field.Mode.REPEATED)
          .build();

  public final Schema BIG_BIGQUERY_SCHEMA =
      Schema.of(
          BIGQUERY_INTEGER_FIELD,
          BIGQUERY_STRING_FIELD,
          BIGQUERY_ARRAY_FIELD,
          BIGQUERY_NESTED_STRUCT_FIELD,
          BIGQUERY_FLOAT_FIELD,
          BIGQUERY_BOOLEAN_FIELD,
          BIGQUERY_BYTES_FIELD,
          BIGQUERY_DATE_FIELD,
          BIGQUERY_TIMESTAMP_FIELD,
          BIGQUERY_JSON_FIELD,
          BIGQUERY_MAP_FIELD);

  public final StructType BIG_SPARK_SCHEMA2 =
      new StructType()
          .add(new StructField("foo", DataTypes.StringType, true, Metadata.empty()))
          .add(new StructField("bar", DataTypes.LongType, true, Metadata.empty()))
          .add(new StructField("required", DataTypes.BooleanType, false, Metadata.empty()))
          .add(
              new StructField(
                  "binary_arr",
                  DataTypes.createArrayType(DataTypes.BinaryType, true),
                  true,
                  Metadata.empty()))
          .add(new StructField("float", DataTypes.DoubleType, true, Metadata.empty()))
          .add(
              new StructField(
                  "numeric", DataTypes.createDecimalType(38, 9), true, Metadata.empty()))
          .add(
              new StructField(
                  "big_numeric", DataTypes.createDecimalType(38, 38), true, Metadata.empty()))
          .add(new StructField("date", DataTypes.DateType, true, Metadata.empty()))
          .add(
              new StructField(
                  "times",
                  new StructType()
                      .add(new StructField("time", DataTypes.LongType, true, Metadata.empty()))
                      .add(
                          new StructField(
                              "timestamp", DataTypes.TimestampType, true, Metadata.empty()))
                      .add(
                          new StructField(
                              "datetime", DataTypes.StringType, true, Metadata.empty())),
                  true,
                  Metadata.empty()))
          .add(SPARK_JSON_FIELD)
          .add(SPARK_MAP_FIELD);

  public final Schema BIG_BIGQUERY_SCHEMA2 =
      Schema.of(
          Field.of("foo", LegacySQLTypeName.STRING),
          Field.of("bar", LegacySQLTypeName.INTEGER),
          Field.newBuilder("required", LegacySQLTypeName.BOOLEAN)
              .setMode(Field.Mode.REQUIRED)
              .build(),
          Field.newBuilder("binary_arr", LegacySQLTypeName.BYTES)
              .setMode(Field.Mode.REPEATED)
              .build(),
          Field.of("float", LegacySQLTypeName.FLOAT),
          Field.newBuilder("numeric", LegacySQLTypeName.NUMERIC)
              .setPrecision(new Long(BQ_NUMERIC_PRECISION))
              .setScale(new Long(BQ_NUMERIC_SCALE))
              .build(),
          Field.newBuilder("big_numeric", LegacySQLTypeName.BIGNUMERIC)
              .setPrecision(new Long(BQ_NUMERIC_PRECISION))
              .setScale(new Long(BQ_BIGNUMERIC_SCALE))
              .build(),
          Field.of("date", LegacySQLTypeName.DATE),
          Field.of(
              "times",
              LegacySQLTypeName.RECORD,
              Field.of("time", LegacySQLTypeName.TIME),
              Field.of("timestamp", LegacySQLTypeName.TIMESTAMP),
              Field.of("datetime", LegacySQLTypeName.DATETIME)),
          BIGQUERY_JSON_FIELD,
          BIGQUERY_MAP_FIELD);

  public final Schema BIG_BIGQUERY_SCHEMA2_WITH_PSEUDO_COLUMNS =
      Schema.of(
          Field.of("foo", LegacySQLTypeName.STRING),
          Field.of("bar", LegacySQLTypeName.INTEGER),
          Field.newBuilder("required", LegacySQLTypeName.BOOLEAN)
              .setMode(Field.Mode.REQUIRED)
              .build(),
          Field.newBuilder("binary_arr", LegacySQLTypeName.BYTES)
              .setMode(Field.Mode.REPEATED)
              .build(),
          Field.of("float", LegacySQLTypeName.FLOAT),
          Field.newBuilder("numeric", LegacySQLTypeName.NUMERIC)
              .setPrecision(new Long(BQ_NUMERIC_PRECISION))
              .setScale(new Long(BQ_NUMERIC_SCALE))
              .build(),
          Field.newBuilder("big_numeric", LegacySQLTypeName.BIGNUMERIC)
              .setPrecision(new Long(BQ_NUMERIC_PRECISION))
              .setScale(new Long(BQ_BIGNUMERIC_SCALE))
              .build(),
          Field.of("date", LegacySQLTypeName.DATE),
          Field.of(
              "times",
              LegacySQLTypeName.RECORD,
              Field.of("time", LegacySQLTypeName.TIME),
              Field.of("timestamp", LegacySQLTypeName.TIMESTAMP),
              Field.of("datetime", LegacySQLTypeName.DATETIME)),
          BIGQUERY_JSON_FIELD,
          BIGQUERY_MAP_FIELD,
          Field.newBuilder("_PARTITIONTIME", LegacySQLTypeName.TIMESTAMP)
              .setMode(Field.Mode.NULLABLE)
              .build(),
          Field.newBuilder("_PARTITIONDATE", LegacySQLTypeName.DATE)
              .setMode(Field.Mode.NULLABLE)
              .build());

  @Test
  public void testSchemaConvertersConfigurationEnableArrowTimestampRebase() {
    SchemaConvertersConfiguration config = SchemaConvertersConfiguration.of(true, 38, 9, false);
    assertThat(config.getEnableArrowTimestampRebase()).isFalse();

    SchemaConvertersConfiguration configDefault = SchemaConvertersConfiguration.createDefault();
    assertThat(configDefault.getEnableArrowTimestampRebase()).isTrue();

    SparkBigQueryConfig sparkConfig = new SparkBigQueryConfig();
    // Default is true
    assertThat(SchemaConvertersConfiguration.from(sparkConfig).getEnableArrowTimestampRebase())
        .isTrue();
  }

  @Test
  public void testConvertAvroDecimals() {
    Schema bqSchema =
        Schema.of(
            Field.newBuilder("numeric_10_2", LegacySQLTypeName.NUMERIC)
                .setPrecision(10L)
                .setScale(2L)
                .build(),
            Field.newBuilder("numeric_10", LegacySQLTypeName.NUMERIC).setPrecision(10L).build(),
            Field.of("big_numeric", LegacySQLTypeName.BIGNUMERIC),
            Field.newBuilder("numeric_10_2_array", LegacySQLTypeName.NUMERIC)
                .setPrecision(10L)
                .setScale(2L)
                .setMode(Mode.REPEATED)
                .build(),
            Field.newBuilder("big_numeric_38_38_array", LegacySQLTypeName.BIGNUMERIC)
                .setPrecision(38L)
                .setScale(38L)
                .setMode(Mode.REPEATED)
                .build());
    org.apache.avro.Schema avroSchema =
        SchemaBuilder.record("root")
            .fields()
            .name("numeric_10_2")
            .type()
            .bytesType()
            .noDefault()
            .name("numeric_10")
            .type()
            .bytesType()
            .noDefault()
            .name("big_numeric")
            .type()
            .bytesType()
            .noDefault()
            .name("numeric_10_2_array")
            .type()
            .array()
            .items()
            .bytesType()
            .noDefault()
            .name("big_numeric_38_38_array")
            .type()
            .array()
            .items()
            .bytesType()
            .noDefault()
            .endRecord();
    // BigQuery encodes each value with the column's scale: the declared one, 0 when only the
    // precision is declared, and 38 for an unparameterized BIGNUMERIC.
    GenericData.Record record = new GenericData.Record(avroSchema);
    record.put("numeric_10_2", avroDecimal("1.23", 2));
    record.put("numeric_10", avroDecimal("7", 0));
    record.put("big_numeric", avroDecimal("1.5", 38));
    record.put("numeric_10_2_array", Arrays.asList(avroDecimal("1.23", 2), avroDecimal("4.56", 2)));
    record.put(
        "big_numeric_38_38_array",
        Arrays.asList(avroDecimal("0.000001", 38), avroDecimal("0.5", 38)));

    SchemaConverters schemaConverters =
        SchemaConverters.from(SchemaConvertersConfiguration.of(true, 38, 10));
    InternalRow row = toUnsafeRow(schemaConverters, bqSchema, record, Optional.empty());

    assertThat(row.getDecimal(0, 10, 2).toJavaBigDecimal()).isEqualTo(new BigDecimal("1.23"));
    assertThat(row.getDecimal(1, 10, 0).toJavaBigDecimal()).isEqualTo(new BigDecimal("7"));
    assertThat(row.getDecimal(2, 38, 10).toJavaBigDecimal())
        .isEqualTo(new BigDecimal("1.5000000000"));
    ArrayData numerics = row.getArray(3);
    assertThat(numerics.getDecimal(0, 10, 2).toJavaBigDecimal()).isEqualTo(new BigDecimal("1.23"));
    assertThat(numerics.getDecimal(1, 10, 2).toJavaBigDecimal()).isEqualTo(new BigDecimal("4.56"));
    ArrayData bigNumerics = row.getArray(4);
    assertThat(bigNumerics.isNullAt(0)).isFalse();
    assertThat(bigNumerics.getDecimal(0, 38, 38).toJavaBigDecimal())
        .isEqualTo(new BigDecimal("0.000001").setScale(38));
    assertThat(bigNumerics.getDecimal(1, 38, 38).toJavaBigDecimal())
        .isEqualTo(new BigDecimal("0.5").setScale(38));
  }

  private static ByteBuffer avroDecimal(String value, int scale) {
    return ByteBuffer.wrap(new BigDecimal(value).setScale(scale).unscaledValue().toByteArray());
  }

  @Test
  public void testConvertAvroMaps() {
    Field mapField =
        Field.newBuilder(
                "map",
                LegacySQLTypeName.RECORD,
                Field.newBuilder("key", LegacySQLTypeName.STRING).setMode(Mode.REQUIRED).build(),
                Field.of("value", LegacySQLTypeName.INTEGER))
            .setMode(Mode.REPEATED)
            .build();
    Schema bqSchema =
        Schema.of(
            mapField,
            Field.of("struct", LegacySQLTypeName.RECORD, mapField),
            Field.newBuilder("empty_map", LegacySQLTypeName.RECORD, mapField.getSubFields())
                .setMode(Mode.REPEATED)
                .build());
    org.apache.avro.Schema entrySchema =
        SchemaBuilder.record("entry")
            .fields()
            .requiredString("key")
            .optionalLong("value")
            .endRecord();
    org.apache.avro.Schema structSchema =
        SchemaBuilder.record("struct")
            .fields()
            .name("map")
            .type()
            .array()
            .items(entrySchema)
            .noDefault()
            .endRecord();
    org.apache.avro.Schema avroSchema =
        SchemaBuilder.record("root")
            .fields()
            .name("map")
            .type()
            .array()
            .items(entrySchema)
            .noDefault()
            .name("struct")
            .type(structSchema)
            .noDefault()
            .name("empty_map")
            .type()
            .array()
            .items(entrySchema)
            .noDefault()
            .endRecord();
    List<GenericRecord> entries =
        Arrays.asList(avroMapEntry(entrySchema, "a", 1L), avroMapEntry(entrySchema, "b", null));
    GenericData.Record struct = new GenericData.Record(structSchema);
    struct.put("map", entries);
    GenericData.Record record = new GenericData.Record(avroSchema);
    record.put("map", entries);
    record.put("struct", struct);
    record.put("empty_map", Arrays.asList());

    SchemaConverters schemaConverters = SchemaConverters.from(SCHEMA_CONVERTERS_CONFIGURATION);
    StructType sparkSchema = schemaConverters.toSpark(bqSchema);
    Map<String, Long> expected = new LinkedHashMap<>();
    expected.put("a", 1L);
    expected.put("b", null);
    // Without a requested schema, as in DataSource V2 reads, and with the Spark schema of the
    // table as the requested schema, as in DataSource V1 reads.
    for (Optional<StructType> requestedSchema :
        Arrays.asList(Optional.<StructType>empty(), Optional.of(sparkSchema))) {
      InternalRow row = toUnsafeRow(schemaConverters, bqSchema, record, requestedSchema);
      assertThat(toJavaMap(row.getMap(0))).containsExactlyEntriesIn(expected).inOrder();
      assertThat(toJavaMap(row.getStruct(1, 1).getMap(0)))
          .containsExactlyEntriesIn(expected)
          .inOrder();
      assertThat(toJavaMap(row.getMap(2))).isEmpty();
    }
  }

  private static GenericRecord avroMapEntry(
      org.apache.avro.Schema entrySchema, String key, Long value) {
    GenericData.Record entry = new GenericData.Record(entrySchema);
    entry.put("key", new Utf8(key));
    entry.put("value", value);
    return entry;
  }

  private static Map<String, Long> toJavaMap(MapData map) {
    Map<String, Long> result = new LinkedHashMap<>();
    for (int i = 0; i < map.numElements(); i++) {
      result.put(
          map.keyArray().getUTF8String(i).toString(),
          map.valueArray().isNullAt(i) ? null : map.valueArray().getLong(i));
    }
    return result;
  }

  /**
   * Converts an Avro record the way the Avro read path does, then copies it into an UnsafeRow as
   * Spark does, which is where a value that doesn't match the column's Spark type surfaces.
   */
  private static InternalRow toUnsafeRow(
      SchemaConverters schemaConverters,
      Schema bqSchema,
      GenericRecord record,
      Optional<StructType> requestedSchema) {
    List<String> names =
        bqSchema.getFields().stream().map(Field::getName).collect(Collectors.toList());
    InternalRow row =
        schemaConverters.convertToInternalRow(bqSchema, names, record, requestedSchema);
    return UnsafeProjection.create(schemaConverters.toSpark(bqSchema)).apply(row);
  }

  private StructField simpleStructField(String name, DataType dataType) {
    return StructField.apply(name, dataType, /* nullable */ true, Metadata.empty());
  }
  /* TODO: translate BigQuery to Spark row conversion tests, from SchemaIteratorSuite.scala
  private final List<String> BIG_SCHEMA_NAMES_INORDER = Arrays.asList(
          new String[]{"Number", "String", "Array", "Struct", "Float", "Boolean", "Numeric"});

  private final org.apache.avro.Schema AVRO_SCHEMA = createAvroSchema();
  private final org.apache.avro.Schema createAvroSchema() throws AssumptionViolatedException {
      try {
          org.apache.avro.Schema avroSchema = new org.apache.avro.Schema.Parser().
                  parse(this.getClass().getResourceAsStream("/alltypes.avroschema.json"));
          return avroSchema;
      } catch (IOException e) {
          throw new AssumptionViolatedException("Could not create AVRO_SCHEMA", e);
      }
  }
   */
}
