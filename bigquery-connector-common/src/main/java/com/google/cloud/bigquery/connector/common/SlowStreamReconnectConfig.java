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
package com.google.cloud.bigquery.connector.common;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Ticker;
import java.util.concurrent.TimeUnit;

/**
 * Internal thresholds and shared state for detecting and reconnecting slow ReadRows streams.
 *
 * <p>A stream is evaluated over consecutive windows of {@code windowNanos}, starting at the first
 * response of each call (so stream startup latency is excluded). In each window, the iterator
 * measures server-side wait time (the time during which responses were requested but not yet
 * received), excluding time spent by the consumer. A window is considered slow when all of the
 * following hold:
 *
 * <ul>
 *   <li>it has at least {@code minResponses} responses,
 *   <li>no response in the window reported server-side throttling ({@code throttle_percent > 0}),
 *   <li>wait time / window duration is at least {@code minWaitFraction},
 *   <li>bytes / wait time is below {@code slowBytesPerSecond}, and
 *   <li>bytes / wait time times {@code relativeFactor} is below the median rate of other active and
 *       recently finished streams of the same read session in {@code stats}. Without a peer
 *       reference in the same session, the stream is not reconnected.
 * </ul>
 *
 * <p>Thresholds are intentionally kept as internal constants rather than user-facing Spark options
 * while the {@code readRowsSlowStreamReconnect} feature is experimental, to keep configuration
 * minimal and avoid misconfigurations that could cause reconnect storms.
 */
final class SlowStreamReconnectConfig {

  static final long DEFAULT_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(10);
  static final int DEFAULT_MIN_RESPONSES = 20;
  static final double DEFAULT_MIN_WAIT_FRACTION = 0.8;
  // 20 MB/s absolute floor: catches congested paths while avoiding false positives on normal reads.
  static final double DEFAULT_SLOW_BYTES_PER_SECOND = 20_000_000.0;
  static final double DEFAULT_RELATIVE_FACTOR = 5.0;
  static final int DEFAULT_MAX_RECONNECTS_PER_STREAM = 2;
  // Covers typical transient path congestion recovery while allowing fallback if all channels cool.
  static final long DEFAULT_CHANNEL_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(60);
  // Minimum wait time before a short completed stream is retained as a peer reference.
  static final long DEFAULT_MIN_COMPLETED_STREAM_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(500);

  final long windowNanos;
  final int minResponses;
  final double minWaitFraction;
  final double slowBytesPerSecond;
  final double relativeFactor;
  final int maxReconnectsPerStream;
  final long channelCooldownNanos;
  final long minCompletedStreamWaitNanos;
  final ReadRowsThroughputStats stats;
  final Ticker ticker;

  static SlowStreamReconnectConfig defaults(ReadRowsThroughputStats stats) {
    return new SlowStreamReconnectConfig(
        DEFAULT_WINDOW_NANOS,
        DEFAULT_MIN_RESPONSES,
        DEFAULT_MIN_WAIT_FRACTION,
        DEFAULT_SLOW_BYTES_PER_SECOND,
        DEFAULT_RELATIVE_FACTOR,
        DEFAULT_MAX_RECONNECTS_PER_STREAM,
        DEFAULT_CHANNEL_COOLDOWN_NANOS,
        DEFAULT_MIN_COMPLETED_STREAM_WAIT_NANOS,
        stats,
        Ticker.systemTicker());
  }

  @VisibleForTesting
  SlowStreamReconnectConfig(
      long windowNanos,
      int minResponses,
      double minWaitFraction,
      double slowBytesPerSecond,
      double relativeFactor,
      int maxReconnectsPerStream,
      long channelCooldownNanos,
      long minCompletedStreamWaitNanos,
      ReadRowsThroughputStats stats,
      Ticker ticker) {
    Preconditions.checkArgument(windowNanos > 0, "windowNanos must be positive");
    Preconditions.checkArgument(minResponses > 0, "minResponses must be positive");
    Preconditions.checkArgument(
        minWaitFraction >= 0.0 && minWaitFraction <= 1.0,
        "minWaitFraction must be between 0 and 1");
    Preconditions.checkArgument(slowBytesPerSecond > 0, "slowBytesPerSecond must be positive");
    Preconditions.checkArgument(relativeFactor > 0, "relativeFactor must be positive");
    Preconditions.checkArgument(
        maxReconnectsPerStream >= 0, "maxReconnectsPerStream must be non-negative");
    Preconditions.checkArgument(
        channelCooldownNanos >= 0, "channelCooldownNanos must be non-negative");
    Preconditions.checkArgument(
        minCompletedStreamWaitNanos > 0, "minCompletedStreamWaitNanos must be positive");
    this.windowNanos = windowNanos;
    this.minResponses = minResponses;
    this.minWaitFraction = minWaitFraction;
    this.slowBytesPerSecond = slowBytesPerSecond;
    this.relativeFactor = relativeFactor;
    this.maxReconnectsPerStream = maxReconnectsPerStream;
    this.channelCooldownNanos = channelCooldownNanos;
    this.minCompletedStreamWaitNanos = minCompletedStreamWaitNanos;
    this.stats = Preconditions.checkNotNull(stats, "stats");
    this.ticker = Preconditions.checkNotNull(ticker, "ticker");
  }
}
