/*
 * Copyright 2022 Google LLC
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
package com.google.cloud.spark.bigquery;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.cloud.spark.bigquery.write.IntermediateDataCleaner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Optional;
import java.util.TimeZone;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Progressable;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.sources.IsNotNull;
import org.apache.spark.sql.types.Metadata;
import org.junit.Test;

public class SparkBigQueryUtilTest {

  private SQLConf sqlConf;

  @Test
  public void testGetJobIdInternal_hasTagsAndAppId() {
    String jobId =
        SparkBigQueryUtil.getJobIdInternal(
            "dataproc_hash_2cc09905-1a77-3473-9070-d067ea047f4f,dataproc_job_56324553ed9110908c83b6317f4faab,dataproc_master_index_0,dataproc_uuid_4342a069-0b69-504e-bea4-44986422f720",
            "application_1646959792249_0001");
    assertThat(jobId).isEqualTo("dataproc_job_56324553ed9110908c83b6317f4faab");
  }

  @Test
  public void testGetJobIdInternal_missingTags_hasAppId() {
    String jobId = SparkBigQueryUtil.getJobIdInternal("missing", "application_1646959792249_0001");
    assertThat(jobId).isEqualTo("application_1646959792249_0001");
  }

  @Test
  public void testGetJobIdInternal_missingBoth() {
    String jobId = SparkBigQueryUtil.getJobIdInternal("missing", "");
    assertThat(jobId).isEqualTo("");
  }

  @Test
  public void testSaveModeToWriteDisposition() {
    assertThat(SparkBigQueryUtil.saveModeToWriteDisposition(SaveMode.ErrorIfExists))
        .isEqualTo(JobInfo.WriteDisposition.WRITE_EMPTY);
    assertThat(SparkBigQueryUtil.saveModeToWriteDisposition(SaveMode.Append))
        .isEqualTo(JobInfo.WriteDisposition.WRITE_APPEND);
    assertThat(SparkBigQueryUtil.saveModeToWriteDisposition(SaveMode.Ignore))
        .isEqualTo(JobInfo.WriteDisposition.WRITE_APPEND);
    assertThat(SparkBigQueryUtil.saveModeToWriteDisposition(SaveMode.Overwrite))
        .isEqualTo(JobInfo.WriteDisposition.WRITE_TRUNCATE);
    assertThrows(
        IllegalArgumentException.class, () -> SparkBigQueryUtil.saveModeToWriteDisposition(null));
  }

  @Test
  public void testParseSimpleTableId() {
    SparkSession spark = SparkSession.builder().master("local").getOrCreate();
    ImmutableMap<String, String> options = ImmutableMap.of("table", "dataset.table");
    TableId tableId = SparkBigQueryUtil.parseSimpleTableId(spark, options);
    assertThat(tableId.getDataset()).isEqualTo("dataset");
    assertThat(tableId.getTable()).isEqualTo("table");
  }

  @Test
  public void testIsJson_SqlTypeJson() {
    Metadata metadata = Metadata.fromJson("{\"sqlType\":\"JSON\"}");
    assertThat(SparkBigQueryUtil.isJson(metadata)).isTrue();
  }

  @Test
  public void testIsJson_SqlTypeOther() {
    Metadata metadata = Metadata.fromJson("{\"sqlType\":\"OTHER\"}");
    assertThat(SparkBigQueryUtil.isJson(metadata)).isFalse();
  }

  @Test
  public void testIsJson_NoSqlType() {
    Metadata metadata = Metadata.empty();
    assertThat(SparkBigQueryUtil.isJson(metadata)).isFalse();
  }

  @Test
  public void testExtractPartitionFilters_no_match() {
    ImmutableList<Filter> filters =
        SparkBigQueryUtil.extractPartitionAndClusteringFilters(
            TableInfo.of(
                TableId.of("dataset", "table"),
                StandardTableDefinition.newBuilder()
                    .setTimePartitioning(
                        TimePartitioning.newBuilder(TimePartitioning.Type.DAY)
                            .setField("foo")
                            .build())
                    .build()),
            ImmutableList.of(IsNotNull.apply("bar")));
    assertThat(filters).isEmpty();
  }

  @Test
  public void testExtractPartitionFilters_has_match() {
    ImmutableList<Filter> filters =
        SparkBigQueryUtil.extractPartitionAndClusteringFilters(
            TableInfo.of(
                TableId.of("dataset", "table"),
                StandardTableDefinition.newBuilder()
                    .setTimePartitioning(
                        TimePartitioning.newBuilder(TimePartitioning.Type.DAY)
                            .setField("foo")
                            .build())
                    .build()),
            ImmutableList.of(IsNotNull.apply("foo")));
    assertThat(filters).hasSize(1);
    assertThat(filters.get(0).references()).asList().containsExactly("foo");
  }

  @Test
  public void testExtractJobLabels_no_labels() {
    ImmutableMap<String, String> labels = SparkBigQueryUtil.extractJobLabels(new SparkConf());
    assertThat(labels).isEmpty();
  }

  @Test
  public void testExtractJobLabels_with_labels() {
    SparkConf sparkConf = new SparkConf();
    sparkConf.set(
        "spark.yarn.tags",
        "dataproc_hash_d371badb-9112-3812-8284-ee81f54d3558,dataproc_job_d8f27392957446dbbd7dc28df568e4eb,dataproc_master_index_0,dataproc_uuid_df379ef3-eeda-3234-8941-e1a36a1959a3");
    ImmutableMap<String, String> labels = SparkBigQueryUtil.extractJobLabels(sparkConf);
    assertThat(labels).hasSize(2);
    assertThat(labels).containsEntry("dataproc_job_id", "d8f27392957446dbbd7dc28df568e4eb");
    assertThat(labels).containsEntry("dataproc_job_uuid", "df379ef3-eeda-3234-8941-e1a36a1959a3");
  }

  @Test
  public void testSparkDateToBigQuery() {
    assertThat(SparkBigQueryUtil.sparkDateToBigQuery(16929L)).isEqualTo(16929L);
    assertThat(SparkBigQueryUtil.sparkDateToBigQuery(Date.valueOf("2016-05-08"))).isEqualTo(16929);
    assertThat(SparkBigQueryUtil.sparkDateToBigQuery(LocalDate.of(2016, 5, 8))).isEqualTo(16929);
  }

  @Test
  public void testSparkTimestampToBigQuery() {
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    assertThat(SparkBigQueryUtil.sparkTimestampToBigQuery(10L)).isEqualTo(10L);
    assertThat(
            SparkBigQueryUtil.sparkTimestampToBigQuery(Timestamp.valueOf("2016-05-08 00:00:01.01")))
        .isEqualTo(1462665601010000L);
    assertThat(
            SparkBigQueryUtil.sparkTimestampToBigQuery(Instant.parse("2016-05-08T00:00:01.010Z")))
        .isEqualTo(1462665601010000L);
  }

  @Test
  public void testGetBucketAndScheme_validBuckets() {
    assertThat(SparkBigQueryUtil.getBucketAndScheme("my-bucket")).isEqualTo("gs://my-bucket");
    assertThat(SparkBigQueryUtil.getBucketAndScheme("my-bucket/prefix"))
        .isEqualTo("gs://my-bucket/prefix");
    assertThat(SparkBigQueryUtil.getBucketAndScheme("gs://my-bucket")).isEqualTo("gs://my-bucket");
    assertThat(SparkBigQueryUtil.getBucketAndScheme("gs://my-bucket/prefix"))
        .isEqualTo("gs://my-bucket/prefix");
  }

  @Test
  public void testGetBucketAndScheme_rejectsInvalidSchemesAndBuckets() {
    ImmutableList<String> nonGcsSchemes =
        ImmutableList.of(
            "file:///etc/passwd",
            "file:/etc/passwd",
            "hdfs://namenode:8020/tmp",
            "hdfs:/tmp",
            "ftp://example.com/data",
            "s3a://bucket/path",
            "GS://my-bucket",
            "gs:/my-bucket");
    for (String bucket : nonGcsSchemes) {
      IllegalArgumentException e =
          assertThrows(
              "Expected IllegalArgumentException for: " + bucket,
              IllegalArgumentException.class,
              () -> SparkBigQueryUtil.getBucketAndScheme(bucket));
      assertThat(e)
          .hasMessageThat()
          .isEqualTo("BigQuery can load data only from GCS. Please provide a GCS bucket name");
    }

    ImmutableList<String> invalidBucketUris =
        ImmutableList.of(
            "gs:///path",
            "gs://file://evil",
            "gs://user@my-bucket",
            "user@my-bucket",
            "/local/path");
    for (String bucket : invalidBucketUris) {
      IllegalArgumentException e =
          assertThrows(
              "Expected IllegalArgumentException for: " + bucket,
              IllegalArgumentException.class,
              () -> SparkBigQueryUtil.getBucketAndScheme(bucket));
      assertThat(e).hasMessageThat().isEqualTo("Invalid GCS bucket URI: " + bucket);
    }

    // Malformed URIs rejected by Hadoop Path's URI validation
    IllegalArgumentException relativeGsException =
        assertThrows(
            IllegalArgumentException.class,
            () -> SparkBigQueryUtil.getBucketAndScheme("gs:my-bucket"));
    assertThat(relativeGsException).hasMessageThat().contains("Relative path in absolute URI");
    IllegalArgumentException emptyAuthorityException =
        assertThrows(
            IllegalArgumentException.class, () -> SparkBigQueryUtil.getBucketAndScheme("gs://"));
    assertThat(emptyAuthorityException).hasMessageThat().contains("gs://");

    for (String bucket : ImmutableList.of("", "   ")) {
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class, () -> SparkBigQueryUtil.getBucketAndScheme(bucket));
      assertThat(e).hasMessageThat().isEqualTo("GCS bucket name must not be null or empty");
    }
    IllegalArgumentException nullException =
        assertThrows(
            IllegalArgumentException.class, () -> SparkBigQueryUtil.getBucketAndScheme(null));
    assertThat(nullException)
        .hasMessageThat()
        .isEqualTo("GCS bucket name must not be null or empty");
  }

  @Test
  public void testCreateGcsPath_rejectsNonGcsSchemes() {
    Configuration conf = new Configuration();
    SparkBigQueryConfig tempFileConfig =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table", "temporaryGcsBucket", "file:///tmp/evil"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    IllegalArgumentException tempFileException =
        assertThrows(
            IllegalArgumentException.class,
            () -> SparkBigQueryUtil.createGcsPath(tempFileConfig, conf, "app-1"));
    assertThat(tempFileException)
        .hasMessageThat()
        .isEqualTo("BigQuery can load data only from GCS. Please provide a GCS bucket name");

    SparkBigQueryConfig persistentHdfsConfig =
        SparkBigQueryConfig.from(
            ImmutableMap.of(
                "table",
                "dataset.table",
                "persistentGcsBucket",
                "hdfs://namenode:8020/tmp",
                "persistentGcsPath",
                "sub/path"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    IllegalArgumentException persistentHdfsException =
        assertThrows(
            IllegalArgumentException.class,
            () -> SparkBigQueryUtil.createGcsPath(persistentHdfsConfig, conf, "app-1"));
    assertThat(persistentHdfsException)
        .hasMessageThat()
        .isEqualTo("BigQuery can load data only from GCS. Please provide a GCS bucket name");

    SparkBigQueryConfig strippedUserInfoConfig =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table", "temporaryGcsBucket", "gs://user@my-bucket"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    IllegalArgumentException strippedUserInfoException =
        assertThrows(
            IllegalArgumentException.class,
            () -> SparkBigQueryUtil.createGcsPath(strippedUserInfoConfig, conf, "app-1"));
    assertThat(strippedUserInfoException)
        .hasMessageThat()
        .isEqualTo("Invalid GCS bucket URI: user@my-bucket");
  }

  @Test
  public void testCreateGcsPath_precedenceMatchesIntermediateDataCleaner() {
    Configuration conf = new Configuration();
    conf.set("fs.gs.impl", StubNonExistentGsFileSystem.class.getName());
    conf.setBoolean("fs.gs.impl.disable.cache", true);

    // Explicit temporaryGcsBucket + persistentGcsBucket (without persistentGcsPath)
    SparkBigQueryConfig explicitTempAndPersistentBucketOnly =
        SparkBigQueryConfig.from(
            ImmutableMap.of(
                "table",
                "dataset.table",
                "temporaryGcsBucket",
                "temp-bucket",
                "persistentGcsBucket",
                "persistent-bucket"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    Path persistentUniquePath =
        SparkBigQueryUtil.createGcsPath(explicitTempAndPersistentBucketOnly, conf, "app-1");
    assertThat(persistentUniquePath.toString())
        .startsWith("gs://persistent-bucket/.spark-bigquery-app-1-");
    assertThat(
            SparkBigQueryUtil.createIntermediateDataCleaner(
                explicitTempAndPersistentBucketOnly, persistentUniquePath, conf))
        .isEmpty();

    // Explicit temporaryGcsBucket + persistentGcsBucket + persistentGcsPath
    SparkBigQueryConfig explicitTempAndPersistentPath =
        SparkBigQueryConfig.from(
            ImmutableMap.of(
                "table",
                "dataset.table",
                "temporaryGcsBucket",
                "temp-bucket",
                "persistentGcsBucket",
                "persistent-bucket",
                "persistentGcsPath",
                "my/path"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    Path persistentExplicitPath =
        SparkBigQueryUtil.createGcsPath(explicitTempAndPersistentPath, conf, "app-1");
    assertThat(persistentExplicitPath.toString()).isEqualTo("gs://persistent-bucket/my/path");
    assertThat(
            SparkBigQueryUtil.createIntermediateDataCleaner(
                explicitTempAndPersistentPath, persistentExplicitPath, conf))
        .isEmpty();

    // Temporary bucket only
    SparkBigQueryConfig tempOnlyConfig =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table", "temporaryGcsBucket", "temp-bucket"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    Path tempPath = SparkBigQueryUtil.createGcsPath(tempOnlyConfig, conf, "app-1");
    assertThat(tempPath.toString()).startsWith("gs://temp-bucket/.spark-bigquery-app-1-");
    assertThat(SparkBigQueryUtil.createIntermediateDataCleaner(tempOnlyConfig, tempPath, conf))
        .isPresent();
  }

  public static class StubNonExistentGsFileSystem extends FileSystem {
    private URI uri;

    @Override
    public void initialize(URI name, Configuration conf) throws IOException {
      super.initialize(name, conf);
      this.uri = name;
    }

    @Override
    public URI getUri() {
      return uri;
    }

    @Override
    public boolean exists(Path f) {
      return false;
    }

    @Override
    public FSDataInputStream open(Path f, int bufferSize) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FSDataOutputStream create(
        Path f,
        FsPermission permission,
        boolean overwrite,
        int bufferSize,
        short replication,
        long blockSize,
        Progressable progress) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FSDataOutputStream append(Path f, int bufferSize, Progressable progress) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean rename(Path src, Path dst) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean delete(Path f, boolean recursive) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileStatus[] listStatus(Path f) throws FileNotFoundException {
      throw new FileNotFoundException(f.toString());
    }

    @Override
    public void setWorkingDirectory(Path newDir) {
      // No-op stub for unit tests
    }

    @Override
    public Path getWorkingDirectory() {
      return new Path("/");
    }

    @Override
    public boolean mkdirs(Path f, FsPermission permission) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileStatus getFileStatus(Path f) throws FileNotFoundException {
      throw new FileNotFoundException(f.toString());
    }
  }

  @Test
  public void testCreateIntermediateDataCleaner_skipsWhenPersistentGcsBucketConfigured() {
    Configuration conf = new Configuration();
    conf.set("fs.gs.system.bucket", "dataproc-system-bucket");
    Path gcsPath = new Path("gs://persistent-bucket/my/path");

    // Both explicit temporaryGcsBucket and persistentGcsBucket + persistentGcsPath
    SparkBigQueryConfig explicitTempAndPersistentPath =
        SparkBigQueryConfig.from(
            ImmutableMap.of(
                "table",
                "dataset.table",
                "temporaryGcsBucket",
                "temp-bucket",
                "persistentGcsBucket",
                "persistent-bucket",
                "persistentGcsPath",
                "my/path"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    assertThat(
            SparkBigQueryUtil.createIntermediateDataCleaner(
                explicitTempAndPersistentPath, gcsPath, conf))
        .isEmpty();

    // Dataproc fs.gs.system.bucket default + persistentGcsBucket + persistentGcsPath
    SparkBigQueryConfig systemBucketAndPersistentPath =
        SparkBigQueryConfig.from(
            ImmutableMap.of(
                "table",
                "dataset.table",
                "persistentGcsBucket",
                "persistent-bucket",
                "persistentGcsPath",
                "my/path"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    assertThat(
            SparkBigQueryUtil.createIntermediateDataCleaner(
                systemBucketAndPersistentPath, gcsPath, conf))
        .isEmpty();

    // Dataproc fs.gs.system.bucket default + persistentGcsBucket only
    SparkBigQueryConfig systemBucketAndPersistentBucketOnly =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table", "persistentGcsBucket", "persistent-bucket"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    assertThat(
            SparkBigQueryUtil.createIntermediateDataCleaner(
                systemBucketAndPersistentBucketOnly, gcsPath, conf))
        .isEmpty();

    // Temporary bucket only (via Dataproc fs.gs.system.bucket default)
    SparkBigQueryConfig tempOnlyConfig =
        SparkBigQueryConfig.from(
            ImmutableMap.of("table", "dataset.table"),
            ImmutableMap.of(),
            conf,
            ImmutableMap.of(),
            1,
            new SQLConf(),
            "3.5.0",
            Optional.empty(),
            true);
    Optional<IntermediateDataCleaner> cleaner =
        SparkBigQueryUtil.createIntermediateDataCleaner(
            tempOnlyConfig, new Path("gs://dataproc-system-bucket/.spark-bigquery-1"), conf);
    assertThat(cleaner).isPresent();
  }
}
