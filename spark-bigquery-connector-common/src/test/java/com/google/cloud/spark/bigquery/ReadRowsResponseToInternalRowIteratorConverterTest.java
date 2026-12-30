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
package com.google.cloud.spark.bigquery;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.google.cloud.bigquery.connector.common.BigQueryStorageReadRowsTracer;
import com.google.cloud.bigquery.connector.common.BigQueryUtil;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import org.apache.spark.sql.catalyst.InternalRow;
import org.junit.Test;

public class ReadRowsResponseToInternalRowIteratorConverterTest {

  @Test
  public void testEmptyProjectionEmitsRowCountEmptyRowsAndReportsTracer() {
    BigQueryStorageReadRowsTracer tracer = mock(BigQueryStorageReadRowsTracer.class);
    ReadRowsResponseToInternalRowIteratorConverter converter =
        ReadRowsResponseToInternalRowIteratorConverter.emptyProjection(Optional.of(tracer));
    ReadRowsResponse response =
        ReadRowsResponse.newBuilder().setRowCount(3).setUncompressedByteSize(128).build();

    Iterator<InternalRow> iterator = converter.convert(response);
    List<InternalRow> rows = new ArrayList<>();
    iterator.forEachRemaining(rows::add);

    assertThat(rows).hasSize(3);
    for (InternalRow row : rows) {
      assertThat(row.numFields()).isEqualTo(0);
    }
    assertThrows(NoSuchElementException.class, iterator::next);
    verify(tracer).rowsParseFinished(3L);
    assertThat(converter.getBatchSizeInBytes(response)).isEqualTo(128);
  }

  @Test
  public void testEmptyProjectionZeroAndNegativeRowCountsAndSerialization() {
    ReadRowsResponseToInternalRowIteratorConverter converter =
        BigQueryUtil.verifySerialization(
            ReadRowsResponseToInternalRowIteratorConverter.emptyProjection());

    ReadRowsResponse zeroRows = ReadRowsResponse.newBuilder().setRowCount(0).build();
    Iterator<InternalRow> zeroIterator = converter.convert(zeroRows);
    assertThat(zeroIterator.hasNext()).isFalse();
    assertThrows(NoSuchElementException.class, zeroIterator::next);

    ReadRowsResponse negativeRows = ReadRowsResponse.newBuilder().setRowCount(-1).build();
    Iterator<InternalRow> negativeIterator = converter.convert(negativeRows);
    assertThat(negativeIterator.hasNext()).isFalse();
    assertThat(converter.getBatchSizeInBytes(zeroRows)).isEqualTo(zeroRows.getSerializedSize());
  }
}
