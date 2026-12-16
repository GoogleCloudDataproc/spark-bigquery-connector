/*
 * Copyright 2021 Google LLC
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
package com.google.cloud.spark.bigquery.v2;

import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.spark.bigquery.DataSourceVersion;
import com.google.cloud.spark.bigquery.SparkBigQueryConfig;
import com.google.cloud.spark.bigquery.v2.context.BigQueryDataSourceReaderContext;
import com.google.cloud.spark.bigquery.v2.context.BigQueryDataSourceReaderModule;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Injector;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.SupportsWrite;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.connector.write.WriteBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class Spark31BigQueryTable implements Table, SupportsRead, SupportsWrite {

  public static final ImmutableSet<TableCapability> TABLE_CAPABILITIES =
      ImmutableSet.of(
          TableCapability.BATCH_READ,
          TableCapability.V1_BATCH_WRITE,
          TableCapability.TRUNCATE,
          TableCapability.STREAMING_WRITE);

  protected Injector injector;
  protected Supplier<StructType> schemaSupplier;
  protected TableId tableId;
  protected ImmutableMap<String, String> tableOptions;

  public Spark31BigQueryTable(Injector injector, Supplier<StructType> schemaSupplier) {
    this.injector = injector;
    this.schemaSupplier = schemaSupplier;
    SparkBigQueryConfig config = injector.getInstance(SparkBigQueryConfig.class);
    // if this is a real table then use it
    this.tableId = config.getQuery().isPresent() ? null : config.getTableId();
    ImmutableMap<String, String> inputOptions = config.getInputOptions();
    this.tableOptions = inputOptions != null ? inputOptions : ImmutableMap.of();
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    BigQueryDataSourceReaderContext ctx = createBigQueryDataSourceReaderContext(options);
    return new Spark31BigQueryScanBuilder(ctx);
  }

  protected BigQueryDataSourceReaderContext createBigQueryDataSourceReaderContext(
      CaseInsensitiveStringMap options) {
    SparkBigQueryConfig tableScanConfig =
        SparkBigQueryConfig.from(
            mergeTableAndScanOptions(tableOptions, options),
            ImmutableMap.of(),
            injector.getInstance(DataSourceVersion.class),
            injector.getInstance(SparkSession.class),
            Optional.ofNullable(schemaSupplier.get()),
            true /* tableIsMandatory */,
            Optional.ofNullable(tableId));
    Injector readerInjector =
        injector.createChildInjector(
            new BigQueryDataSourceReaderModule(Optional.of(tableScanConfig)));
    BigQueryDataSourceReaderContext ctx =
        readerInjector.getInstance(BigQueryDataSourceReaderContext.class);
    return ctx;
  }

  @VisibleForTesting
  static Map<String, String> mergeTableAndScanOptions(
      Map<String, String> tableOptions, @Nullable CaseInsensitiveStringMap scanOptions) {
    Map<String, String> scanMap =
        scanOptions != null ? scanOptions.asCaseSensitiveMap() : ImmutableMap.of();
    if (isViewsDisabledOnTable(tableOptions)) {
      rejectViewsEnabledOverride(scanMap);
    }
    Map<String, Map.Entry<String, String>> mergedByLowerKey = new LinkedHashMap<>();
    putNonNullEntriesCaseInsensitive(mergedByLowerKey, tableOptions);
    putNonNullEntriesCaseInsensitive(mergedByLowerKey, scanMap);
    Map<String, String> merged = new LinkedHashMap<>(mergedByLowerKey.size());
    for (Map.Entry<String, String> entry : mergedByLowerKey.values()) {
      merged.put(entry.getKey(), entry.getValue());
    }
    return merged;
  }

  private static void rejectViewsEnabledOverride(Map<String, String> scanMap) {
    for (Map.Entry<String, String> entry : scanMap.entrySet()) {
      String key = entry.getKey();
      if (key == null || !isViewsEnabledKey(key)) {
        continue;
      }
      String value = entry.getValue();
      if (value == null || !"false".equalsIgnoreCase(value.trim())) {
        throw new IllegalArgumentException(
            "Cannot override table-level 'viewsEnabled=false' via scan options.");
      }
    }
  }

  private static void putNonNullEntriesCaseInsensitive(
      Map<String, Map.Entry<String, String>> target, Map<String, String> source) {
    for (Map.Entry<String, String> entry : source.entrySet()) {
      if (entry.getKey() != null && entry.getValue() != null) {
        target.put(entry.getKey().toLowerCase(Locale.ROOT), entry);
      }
    }
  }

  /**
   * Matches {@link SparkBigQueryConfig}'s {@code Boolean.valueOf} parsing: any explicit table-level
   * {@code viewsEnabled} value other than {@code "true"} (case-insensitive) disables views.
   */
  private static boolean isViewsDisabledOnTable(Map<String, String> options) {
    String matchedValue = null;
    for (Map.Entry<String, String> entry : options.entrySet()) {
      if (entry.getKey() != null
          && SparkBigQueryConfig.VIEWS_ENABLED_OPTION.equalsIgnoreCase(entry.getKey())) {
        matchedValue = entry.getValue();
      }
    }
    return matchedValue != null && !"true".equalsIgnoreCase(matchedValue);
  }

  private static boolean isViewsEnabledKey(String key) {
    return SparkBigQueryConfig.VIEWS_ENABLED_OPTION.equalsIgnoreCase(key)
        || ("spark.datasource.bigquery." + SparkBigQueryConfig.VIEWS_ENABLED_OPTION)
            .equalsIgnoreCase(key);
  }

  @Override
  public String name() {
    return injector.getInstance(SparkBigQueryConfig.class).getTableId().getTable();
  }

  @Override
  public StructType schema() {
    return this.schemaSupplier.get();
  }

  @Override
  public Set<TableCapability> capabilities() {
    return TABLE_CAPABILITIES;
  }

  @Override
  public WriteBuilder newWriteBuilder(LogicalWriteInfo info) {
    // SaveMode is not provided by spark 3+, it is handled by the DataFrameWriter
    // The case where mode == SaveMode.Ignore is handled by Spark, so we can assume we can get the
    // context
    return new BigQueryWriteBuilder(injector, info, SaveMode.Append);
  }

  @Override
  public Map<String, String> properties() {
    SparkBigQueryConfig config = injector.getInstance(SparkBigQueryConfig.class);
    ImmutableMap.Builder<String, String> propertiesBuilder =
        ImmutableMap.<String, String>builder()
            .put("openlineage.dataset.namespace", "bigquery")
            .put("openlineage.dataset.storageDatasetFacet.storageLayer", "bigquery");
    if (config.getQuery().isPresent()) {
      propertiesBuilder.put("openlineage.dataset.query", config.getQuery().get());
    } else {
      TableId tableId = config.getTableIdWithExplicitProject();
      propertiesBuilder.put("openlineage.dataset.name", BigQueryUtil.friendlyTableName(tableId));
    }
    return propertiesBuilder.build();
  }
}
