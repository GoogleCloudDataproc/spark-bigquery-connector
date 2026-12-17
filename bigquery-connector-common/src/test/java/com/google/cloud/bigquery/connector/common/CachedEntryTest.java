/*
 * Copyright 2026 Google LLC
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

import java.util.concurrent.TimeUnit;
import org.junit.Test;

public class CachedEntryTest {

  private static final long WRITTEN_AT = 1_000L;
  private static final long ONE_MINUTE = TimeUnit.MINUTES.toNanos(1);

  @Test
  public void testFreshUntilTheTimeToLiveElapses() {
    CachedEntry<String> entry = new CachedEntry<>("value", WRITTEN_AT);

    assertThat(entry.getValue()).isEqualTo("value");
    assertThat(entry.getWrittenAtNanos()).isEqualTo(WRITTEN_AT);
    assertThat(entry.isFresh(WRITTEN_AT, 1)).isTrue();
    assertThat(entry.isFresh(WRITTEN_AT + ONE_MINUTE - 1, 1)).isTrue();
    assertThat(entry.isFresh(WRITTEN_AT + ONE_MINUTE, 1)).isFalse();
    // Each reader applies its own time to live to the same entry.
    assertThat(entry.isFresh(WRITTEN_AT + 2 * ONE_MINUTE, 5)).isTrue();
  }

  @Test
  public void testNonPositiveTimeToLiveIsNeverFresh() {
    CachedEntry<String> entry = new CachedEntry<>("value", WRITTEN_AT);

    assertThat(entry.isFresh(WRITTEN_AT, 0)).isFalse();
    assertThat(entry.isFresh(WRITTEN_AT, -1)).isFalse();
  }

  @Test
  public void testLargeTimeToLiveDoesNotOverflow() {
    CachedEntry<String> entry = new CachedEntry<>("value", WRITTEN_AT);

    assertThat(entry.isFresh(WRITTEN_AT + 1_000 * ONE_MINUTE, Integer.MAX_VALUE)).isTrue();
    assertThat(entry.isFresh(WRITTEN_AT + 1_000 * ONE_MINUTE, Long.MAX_VALUE)).isTrue();
  }

  @Test
  public void testNullValueIsRejected() {
    assertThrows(NullPointerException.class, () -> new CachedEntry<>(null, WRITTEN_AT));
  }
}
