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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.math.LongMath;
import java.util.concurrent.TimeUnit;

/**
 * A value stored in a shared cache together with the time it was written, so that every reader can
 * apply its own time to live instead of the one of the first caller that created the cache.
 *
 * <p>Equality is identity, which lets a reader remove exactly the entry it found stale with {@code
 * cache.asMap().remove(key, entry)}.
 */
final class CachedEntry<V> {

  private static final long NANOS_PER_MINUTE = TimeUnit.MINUTES.toNanos(1);

  private final V value;
  private final long writtenAtNanos;

  CachedEntry(V value, long writtenAtNanos) {
    this.value = checkNotNull(value, "value");
    this.writtenAtNanos = writtenAtNanos;
  }

  V getValue() {
    return value;
  }

  long getWrittenAtNanos() {
    return writtenAtNanos;
  }

  /**
   * Returns true if the entry is younger than {@code ttlMinutes} at {@code nowNanos}, both read
   * from the same {@link com.google.common.base.Ticker}. A reader with a non positive time to live
   * never accepts a cached value.
   */
  boolean isFresh(long nowNanos, long ttlMinutes) {
    return ttlMinutes > 0
        && nowNanos - writtenAtNanos < LongMath.saturatedMultiply(ttlMinutes, NANOS_PER_MINUTE);
  }
}
