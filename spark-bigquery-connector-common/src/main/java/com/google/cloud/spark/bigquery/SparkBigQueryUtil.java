/*
 * Copyright 2020 Google Inc. All Rights Reserved.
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

import static com.google.cloud.bigquery.connector.common.BigQueryConfigurationUtil.DEFAULT_FALLBACK;
import static com.google.cloud.bigquery.connector.common.BigQueryConfigurationUtil.getOptionFromMultipleParams;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.connector.common.BigQueryConfigurationUtil;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.spark.bigquery.write.IntermediateDataCleaner;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMap.Builder;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.validation.constraints.NotNull;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;

/** Spark related utilities */
public class SparkBigQueryUtil {

  private static final String SPARK_YARN_TAGS = "spark.yarn.tags";
  private static final String GCS_SCHEME = "gs";
  private static final String GCS_SCHEME_PREFIX = "gs://";

  public static final String REDACTED_VALUE = "[REDACTED]";
  private static final String DATASOURCE_CONF_PREFIX = "spark.datasource.bigquery.";
  private static final String SPARK_HADOOP_PREFIX = "spark.hadoop.";
  private static final ImmutableSet<String> SENSITIVE_OPTION_KEYS =
      ImmutableSet.of(
          SparkBigQueryConfig.CREDENTIALS_OPTION.toLowerCase(Locale.ROOT),
          SparkBigQueryConfig.GCP_ACCESS_TOKEN_OPTION.toLowerCase(Locale.ROOT),
          SparkBigQueryConfig.ACCESS_TOKEN_PROVIDER_CONFIG_OPTION.toLowerCase(Locale.ROOT),
          SparkBigQueryProxyAndHttpConfig.PROXY_PASSWORD_OPTION.toLowerCase(Locale.ROOT),
          SparkBigQueryProxyAndHttpConfig.GCS_CONFIG_PROXY_PASSWORD_PROPERTY.toLowerCase(
              Locale.ROOT));
  private static final ImmutableList<String> SENSITIVE_KEY_SUBSTRINGS =
      ImmutableList.of(
          "password",
          "passwd",
          "secret",
          "privatekey",
          "private_key",
          "private-key",
          "apikey",
          "api_key",
          "api-key",
          "authtoken",
          "auth_token",
          "auth-token",
          "bearer",
          "authorization");
  private static final ImmutableSet<String> PROXY_ADDRESS_OPTION_KEYS =
      ImmutableSet.of(
          SparkBigQueryProxyAndHttpConfig.PROXY_ADDRESS_OPTION.toLowerCase(Locale.ROOT),
          SparkBigQueryProxyAndHttpConfig.GCS_CONFIG_PROXY_ADDRESS_PROPERTY.toLowerCase(
              Locale.ROOT));

  private static final long MICROS_PER_SECOND = TimeUnit.SECONDS.toMicros(1);
  private static final long MIN_SECONDS = Math.floorDiv(Long.MIN_VALUE, MICROS_PER_SECOND);

  static final Properties BUILD_PROPERTIES = loadBuildProperties();

  static final String CONNECTOR_VERSION = BUILD_PROPERTIES.getProperty("connector.version");

  private static final ImmutableSet<TypeConverter> typeConverters;

  // BigQuery column types that load jobs don't populate from string values in the source files.
  private static final ImmutableSet<LegacySQLTypeName>
      TYPES_WITHOUT_STRING_CONVERSION_IN_LOAD_JOBS =
          ImmutableSet.of(LegacySQLTypeName.DATETIME, LegacySQLTypeName.TIME);

  static {
    ServiceLoader<TypeConverter> serviceLoader = ServiceLoader.load(TypeConverter.class);
    typeConverters = ImmutableSet.copyOf(serviceLoader.iterator());
  }

  private static Properties loadBuildProperties() {
    try {
      Properties buildProperties = new Properties();
      buildProperties.load(
          SparkBigQueryUtil.class.getResourceAsStream("/spark-bigquery-connector.properties"));
      return buildProperties;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Optimizing the URI list for BigQuery load, using the Spark specific file prefix and suffix
   * patterns, based on <code>BigQueryUtil.optimizeLoadUriList()</code>
   *
   * @param uris A list of URIs to be loaded by BigQuery load
   * @return an optimized list of URIs
   */
  public static List<String> optimizeLoadUriListForSpark(List<String> uris) {
    return BigQueryUtil.optimizeLoadUriList(uris, ".*/part-", "-[-\\w\\.]+");
  }

  /**
   * Checks whether temporaryGcsBucket or persistentGcsBucket parameters are present in the config
   * and creates a org.apache.hadoop.fs.Path object backed by GCS. When the indirect write method in
   * dsv1 is used, the data is written first to this GCS path and is then loaded into BigQuery
   *
   * @param config SparkBigQueryConfig
   * @param conf Hadoop configuration parameters
   * @param applicationId A unique identifier for the Spark application
   * @return org.apache.hadoop.fs.Path object backed by GCS
   */
  public static Path createGcsPath(
      SparkBigQueryConfig config, Configuration conf, String applicationId) {
    Path gcsPath;
    try {
      Preconditions.checkArgument(
          config.getTemporaryGcsBucket().isPresent() || config.getPersistentGcsBucket().isPresent(),
          "Either temporary or persistent GCS bucket must be set");

      // Throw exception if persistentGcsPath already exists in persistentGcsBucket
      if (config.getPersistentGcsBucket().isPresent()) {
        if (config.getPersistentGcsPath().isPresent()) {
          gcsPath =
              new Path(
                  String.format(
                      "%s/%s",
                      getBucketAndScheme(config.getPersistentGcsBucket().get()),
                      config.getPersistentGcsPath().get()));
          FileSystem fs = gcsPath.getFileSystem(conf);
          if (fs.exists(gcsPath)) {
            throw new IllegalArgumentException(
                String.format(
                    "Path %s already exists in %s bucket",
                    config.getPersistentGcsPath().get(), config.getPersistentGcsBucket().get()));
          }
        } else {
          gcsPath = getUniqueGcsPath(config.getPersistentGcsBucket().get(), applicationId, conf);
        }
      } else {
        gcsPath = getUniqueGcsPath(config.getTemporaryGcsBucket().get(), applicationId, conf);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return gcsPath;
  }

  private static Path getUniqueGcsPath(String gcsBucket, String applicationId, Configuration conf)
      throws IOException {
    boolean needNewPath = true;
    Path gcsPath = null;
    String gcsBucketAndScheme = getBucketAndScheme(gcsBucket);
    while (needNewPath) {
      gcsPath =
          new Path(
              String.format(
                  "%s/.spark-bigquery-%s-%s",
                  gcsBucketAndScheme, applicationId, UUID.randomUUID()));
      FileSystem fs = gcsPath.getFileSystem(conf);
      needNewPath = fs.exists(gcsPath);
    }

    return gcsPath;
  }

  /**
   * Creates an {@link IntermediateDataCleaner} only when {@link #createGcsPath} targets a temporary
   * GCS bucket. Cleanup is skipped whenever data is written to {@code persistentGcsBucket} (either
   * at an explicit {@code persistentGcsPath} or at a generated unique path in {@code
   * persistentGcsBucket}), as persistent bucket data must not be deleted after loading to BigQuery.
   */
  public static Optional<IntermediateDataCleaner> createIntermediateDataCleaner(
      SparkBigQueryConfig config, Path gcsPath, Configuration conf) {
    if (config.getPersistentGcsBucket().isPresent()) {
      return Optional.empty();
    }
    return config.getTemporaryGcsBucket().map(unused -> new IntermediateDataCleaner(gcsPath, conf));
  }

  @VisibleForTesting
  // Allow only gs:// schemes
  static String getBucketAndScheme(String gcsBucket) {
    Preconditions.checkArgument(
        gcsBucket != null && !gcsBucket.trim().isEmpty(),
        "GCS bucket name must not be null or empty");
    String trimmed = gcsBucket.trim();
    if (trimmed.contains("://") && !trimmed.startsWith(GCS_SCHEME_PREFIX)) {
      throw new IllegalArgumentException(
          "BigQuery can load data only from GCS. Please provide a GCS bucket name");
    }
    Path inputPath = new Path(trimmed);
    String inputScheme = inputPath.toUri().getScheme();
    if (inputScheme != null
        && (!GCS_SCHEME.equals(inputScheme) || !trimmed.startsWith(GCS_SCHEME_PREFIX))) {
      throw new IllegalArgumentException(
          "BigQuery can load data only from GCS. Please provide a GCS bucket name");
    }
    String normalized = inputScheme != null ? trimmed : GCS_SCHEME_PREFIX + trimmed;
    Path normalizedPath = new Path(normalized);
    String scheme = normalizedPath.toUri().getScheme();
    String authority = normalizedPath.toUri().getAuthority();
    Preconditions.checkArgument(
        GCS_SCHEME.equals(scheme)
            && authority != null
            && !authority.isEmpty()
            && !authority.contains(":")
            && !authority.contains("@"),
        "Invalid GCS bucket URI: %s",
        gcsBucket);
    return normalized;
  }

  public static String getJobId(SQLConf sqlConf) {
    return getJobIdInternal(
        sqlConf.getConfString("spark.yarn.tags", "missing"),
        sqlConf.getConfString("spark.app.id", "generated-" + UUID.randomUUID()));
  }

  @VisibleForTesting
  // try to extract the dataproc job first, if not than use the applicationId
  static String getJobIdInternal(String yarnTags, String applicationId) {
    return Stream.of(yarnTags.split(","))
        .filter(tag -> tag.startsWith("dataproc_job_"))
        .findFirst()
        .orElseGet(() -> applicationId);
  }

  public static JobInfo.WriteDisposition saveModeToWriteDisposition(SaveMode saveMode) {
    if (saveMode == SaveMode.ErrorIfExists) {
      return JobInfo.WriteDisposition.WRITE_EMPTY;
    }
    // SaveMode.Ignore is handled in the data source level. If it has arrived here it means tha
    // table does not exist
    if (saveMode == SaveMode.Append || saveMode == SaveMode.Ignore) {
      return JobInfo.WriteDisposition.WRITE_APPEND;
    }
    if (saveMode == SaveMode.Overwrite) {
      return JobInfo.WriteDisposition.WRITE_TRUNCATE;
    }
    throw new IllegalArgumentException("SaveMode " + saveMode + " is currently not supported.");
  }

  public static TableId parseSimpleTableId(SparkSession spark, Map<String, String> options) {
    ImmutableMap<String, String> globalOptions =
        ImmutableMap.copyOf(scalaMapToJavaMap(spark.conf().getAll()));
    return BigQueryConfigurationUtil.parseSimpleTableId(globalOptions, options);
  }

  public static long sparkTimestampToBigQuery(Object sparkValue) {
    if (sparkValue instanceof Long) {
      return ((Number) sparkValue).longValue();
    }

    if (sparkValue instanceof Instant) {
      Instant instant = (Instant) sparkValue;
      long epochSeconds = instant.getEpochSecond();
      if (epochSeconds == MIN_SECONDS) {
        long us = Math.multiplyExact(epochSeconds + 1, MICROS_PER_SECOND);
        return Math.addExact(
            us, TimeUnit.NANOSECONDS.toMicros(instant.getNano()) - MICROS_PER_SECOND);
      } else {
        long us = Math.multiplyExact(epochSeconds, MICROS_PER_SECOND);
        return Math.addExact(us, TimeUnit.NANOSECONDS.toMicros(instant.getNano()));
      }
    }

    // need to return timestamp in epoch microseconds
    Timestamp timestamp = (Timestamp) sparkValue;
    long epochMillis = timestamp.getTime();
    int micros = (timestamp.getNanos() / 1000) % 1000;
    return epochMillis * 1000 + micros;
  }

  public static int sparkDateToBigQuery(Object sparkValue) {
    if (sparkValue instanceof Number) {
      return ((Number) sparkValue).intValue();
    }

    if (sparkValue instanceof LocalDate) {
      LocalDate localDate = (LocalDate) sparkValue;
      return Math.toIntExact(localDate.toEpochDay());
    }

    Date sparkDate = (Date) sparkValue;
    return (int) sparkDate.toLocalDate().toEpochDay();
  }

  public static String getTableNameFromOptions(Map<String, String> options) {
    // options.get("table") when the "table" option is used, options.get("path") is set when
    // .load("table_name) is used
    Optional<String> tableParam =
        getOptionFromMultipleParams(options, ImmutableList.of("table", "path"), DEFAULT_FALLBACK)
            .toJavaUtil();
    String tableParamStr = tableParam.get().trim().replaceAll("\\s+", " ");
    TableId tableId = BigQueryUtil.parseTableId(tableParamStr);
    return BigQueryUtil.friendlyTableName(tableId);
  }

  // scala version agnostic conversion, that's why no JavaConverters are used
  public static <K, V> ImmutableMap<K, V> scalaMapToJavaMap(
      scala.collection.immutable.Map<K, V> map) {
    ImmutableMap.Builder<K, V> result = ImmutableMap.<K, V>builder();
    map.foreach(entry -> result.put(entry._1(), entry._2()));
    return result.build();
  }

  public static boolean isDataFrameShowMethodInStackTrace() {
    for (StackTraceElement stackTraceElement : Thread.currentThread().getStackTrace()) {
      if (stackTraceElement.getClassName().equals("org.apache.spark.sql.Dataset")
          && stackTraceElement.getMethodName().equals("showString")) {
        return true;
      }
    }

    return false;
  }

  public static boolean isJson(Metadata metadata) {
    return metadata.contains("sqlType") && "JSON".equals(metadata.getString("sqlType"));
  }

  public static ImmutableList<Filter> extractPartitionAndClusteringFilters(
      TableInfo table, ImmutableList<Filter> filters) {

    ImmutableList<String> partitionFields = BigQueryUtil.getPartitionFields(table);
    ImmutableList<String> clusteringFields = BigQueryUtil.getClusteringFields(table);

    ImmutableList.Builder<String> filterFields = ImmutableList.builder();
    filterFields.addAll(partitionFields);
    filterFields.addAll(clusteringFields);

    return filterFields.build().stream()
        .flatMap(field -> filtersOnField(filters, field))
        .collect(ImmutableList.toImmutableList());
  }

  @VisibleForTesting
  static Stream<Filter> filtersOnField(ImmutableList<Filter> filters, String field) {
    return filters.stream()
        .filter(
            filter ->
                Stream.of(filter.references()).anyMatch(reference -> reference.equals(field)));
  }

  public static Stream<TypeConverter> getTypeConverterStream() {
    return typeConverters.stream();
  }

  @NotNull
  public static ImmutableMap<String, String> extractJobLabels(SparkConf sparkConf) {
    Builder<String, String> labels = ImmutableMap.builder();
    ImmutableList<String> tags =
        Stream.of(Optional.ofNullable(sparkConf.get(SPARK_YARN_TAGS, null)))
            .filter(Optional::isPresent)
            .flatMap(value -> Stream.of(value.get().split(",")))
            .collect(ImmutableList.toImmutableList());
    tags.stream()
        .filter(tag -> tag.startsWith("dataproc_job_"))
        .findFirst()
        .ifPresent(
            tag ->
                labels.put(
                    "dataproc_job_id",
                    BigQueryUtil.sanitizeLabelValue(tag.substring(tag.lastIndexOf('_') + 1))));
    tags.stream()
        .filter(tag -> tag.startsWith("dataproc_uuid_"))
        .findFirst()
        .ifPresent(
            tag ->
                labels.put(
                    "dataproc_job_uuid",
                    BigQueryUtil.sanitizeLabelValue(tag.substring(tag.lastIndexOf('_') + 1))));
    return labels.build();
  }

  public static boolean isCdcPseudoColumn(StructField field) {
    return BigQueryUtil.CDC_PSEUDO_COLUMNS.contains(field.name().toUpperCase(Locale.ENGLISH));
  }

  /**
   * Verifies that data with the given schema can be loaded into the existing table by the indirect
   * write method. The load job is configured with the existing table's column types (see {@link
   * BigQueryUtil#adjustSchemaIfNeeded}), and BigQuery load jobs don't convert string values from
   * the intermediate files (Parquet, Avro or ORC) into DATETIME or TIME columns. Checking this
   * before the intermediate files are written avoids writing all the data to GCS for a load job
   * that would fail.
   *
   * @param wantedSchema the BigQuery schema converted from the Spark schema of the data
   * @param existingTableSchema the schema of the existing destination table
   * @throws IllegalArgumentException if a STRING field would be loaded into a DATETIME or TIME
   *     column
   */
  public static void verifyIndirectWriteSchemaCompatibility(
      Schema wantedSchema, Schema existingTableSchema) {
    if (existingTableSchema == null) {
      return;
    }
    List<String> incompatibleFields = new ArrayList<>();
    collectStringFieldsLoadedIntoTypesWithoutStringConversion(
        "", wantedSchema.getFields(), existingTableSchema.getFields(), incompatibleFields);
    if (!incompatibleFields.isEmpty()) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot write string columns to existing BigQuery DATETIME or TIME columns with the"
                  + " indirect write method, as BigQuery load jobs do not convert strings to these"
                  + " types: %s. For DATETIME columns, write TimestampNTZType values instead"
                  + " (supported by the Spark 3.4+ specific connectors). Otherwise, use"
                  + " writeMethod=direct, which accepts strings in the canonical DATETIME and TIME"
                  + " formats.",
              String.join(", ", incompatibleFields)));
    }
  }

  private static void collectStringFieldsLoadedIntoTypesWithoutStringConversion(
      String prefix, FieldList wantedFields, FieldList existingFields, List<String> result) {
    // Field names are matched exactly, like in BigQueryUtil.adjustField, which builds the load job
    // schema. When the names differ only in case, the load schema keeps the wanted STRING type
    // rather than the table's column type, so the load job doesn't hit the conversion this method
    // checks for (it fails with a type change error on append, and replaces the column on
    // overwrite).
    Map<String, Field> existingFieldsMap =
        existingFields.stream().collect(Collectors.toMap(Field::getName, Function.identity()));
    for (Field field : wantedFields) {
      Field existingField = existingFieldsMap.get(field.getName());
      if (existingField == null) {
        continue;
      }
      String fieldName = prefix + field.getName();
      if (LegacySQLTypeName.STRING.equals(field.getType())
          && TYPES_WITHOUT_STRING_CONVERSION_IN_LOAD_JOBS.contains(existingField.getType())) {
        result.add(String.format("%s (%s)", fieldName, existingField.getType()));
      } else if (LegacySQLTypeName.RECORD.equals(field.getType())
          && LegacySQLTypeName.RECORD.equals(existingField.getType())) {
        collectStringFieldsLoadedIntoTypesWithoutStringConversion(
            fieldName + ".", field.getSubFields(), existingField.getSubFields(), result);
      }
    }
  }

  /**
   * Returns an unmodifiable copy of {@code options} with sensitive option values (such as
   * credentials, access tokens, proxy passwords, and token provider configurations) replaced by
   * {@link #REDACTED_VALUE} so options can be logged safely.
   */
  public static Map<String, String> redactOptions(Map<String, String> options) {
    if (options == null || options.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<String, String> redacted = Maps.newLinkedHashMapWithExpectedSize(options.size());
    for (Map.Entry<String, String> entry : options.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (value != null && shouldRedactOption(key, value)) {
        redacted.put(key, REDACTED_VALUE);
      } else {
        redacted.put(key, value);
      }
    }
    return Collections.unmodifiableMap(redacted);
  }

  private static boolean shouldRedactOption(String key, String value) {
    if (key == null) {
      return false;
    }
    String normalizedKey = normalizeOptionKey(key);
    if (SENSITIVE_OPTION_KEYS.contains(normalizedKey)) {
      return true;
    }
    if (PROXY_ADDRESS_OPTION_KEYS.contains(normalizedKey) && value.contains("@")) {
      return true;
    }
    for (String sensitiveSubstring : SENSITIVE_KEY_SUBSTRINGS) {
      if (normalizedKey.contains(sensitiveSubstring)) {
        return true;
      }
    }
    return false;
  }

  private static String normalizeOptionKey(String key) {
    String normalized = key.trim().toLowerCase(Locale.ROOT);
    if (normalized.startsWith(DATASOURCE_CONF_PREFIX)) {
      return normalized.substring(DATASOURCE_CONF_PREFIX.length());
    }
    if (normalized.startsWith(SPARK_HADOOP_PREFIX)) {
      return normalized.substring(SPARK_HADOOP_PREFIX.length());
    }
    return normalized;
  }
}
