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
 * <p>A stream is evaluated over consecutive windows of at least {@code windowNanos}, starting at
 * the first response of each call (so stream startup latency is excluded). In each window, the
 * iterator measures server-side wait time (the time during which responses were requested but not
 * yet received), excluding time spent by the consumer. A window closes once both {@code elapsed >=
 * windowNanos} and at least {@code minWindowResponses} responses have arrived (a completely stalled
 * stream delivering 0 responses never re-enters {@code onResponse} and is not detected here).
 *
 * <p>A window's throughput is published to {@code stats} only when no server throttling was
 * reported and {@code wait time / window duration >= minWaitFraction}, so consumer-bound streams
 * cannot inflate the session reference. A window triggers a reconnect when all of the following
 * hold:
 *
 * <ul>
 *   <li>it has at least {@code minWindowResponses} responses,
 *   <li>no response in the window reported server-side throttling ({@code throttle_percent > 0}),
 *   <li>wait time / window duration is at least {@code minWaitFraction},
 *   <li>bytes / wait time is below {@code slowBytesPerSecond}, and
 *   <li>bytes / wait time times {@code relativeFactor} is below the median rate of other active and
 *       recently finished streams of the same read session in {@code stats}. Without a peer
 *       reference in the same session, the stream is not reconnected.
 * </ul>
 *
 * <p>Short streams that complete before a full window are retained as peer references only when
 * they delivered at least {@code minCompletedStreamResponses} responses, waited at least {@code
 * minCompletedStreamWaitNanos}, were not throttled, and had {@code wait time / elapsed >=
 * minWaitFraction}.
 *
 * <p>Thresholds are intentionally kept as internal constants rather than user-facing Spark options
 * while the {@code readRowsSlowStreamReconnect} feature is experimental, to keep configuration
 * minimal and avoid misconfigurations that could cause reconnect storms.
 */
final class SlowStreamReconnectConfig {

  static final long DEFAULT_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(10);
  // Small minimum for full windows (elapsed >= windowNanos) so severely slow streams with large
  // responses are still evaluated instead of discarded and reset.
  static final int DEFAULT_MIN_WINDOW_RESPONSES = 2;
  // Higher minimum for short streams that finish before a full window, avoiding noisy samples.
  static final int DEFAULT_MIN_COMPLETED_STREAM_RESPONSES = 20;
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
  final int minWindowResponses;
  final int minCompletedStreamResponses;
  final double minWaitFraction;
  final double slowBytesPerSecond;
  final double relativeFactor;
  final int maxReconnectsPerStream;
  final long channelCooldownNanos;
  final long minCompletedStreamWaitNanos;
  final ReadRowsThroughputStats stats;
  final Ticker ticker;

  static SlowStreamReconnectConfig defaults(ReadRowsThroughputStats stats) {
    return builder(stats).build();
  }

  @VisibleForTesting
  static Builder builder(ReadRowsThroughputStats stats) {
    return new Builder(stats);
  }

  private SlowStreamReconnectConfig(Builder builder) {
    Preconditions.checkArgument(builder.windowNanos > 0, "windowNanos must be positive");
    Preconditions.checkArgument(
        builder.minWindowResponses > 0, "minWindowResponses must be positive");
    Preconditions.checkArgument(
        builder.minCompletedStreamResponses > 0, "minCompletedStreamResponses must be positive");
    Preconditions.checkArgument(
        builder.minWaitFraction >= 0.0 && builder.minWaitFraction <= 1.0,
        "minWaitFraction must be between 0 and 1");
    Preconditions.checkArgument(
        builder.slowBytesPerSecond > 0, "slowBytesPerSecond must be positive");
    Preconditions.checkArgument(builder.relativeFactor > 0, "relativeFactor must be positive");
    Preconditions.checkArgument(
        builder.maxReconnectsPerStream >= 0, "maxReconnectsPerStream must be non-negative");
    Preconditions.checkArgument(
        builder.channelCooldownNanos >= 0, "channelCooldownNanos must be non-negative");
    Preconditions.checkArgument(
        builder.minCompletedStreamWaitNanos > 0, "minCompletedStreamWaitNanos must be positive");
    this.windowNanos = builder.windowNanos;
    this.minWindowResponses = builder.minWindowResponses;
    this.minCompletedStreamResponses = builder.minCompletedStreamResponses;
    this.minWaitFraction = builder.minWaitFraction;
    this.slowBytesPerSecond = builder.slowBytesPerSecond;
    this.relativeFactor = builder.relativeFactor;
    this.maxReconnectsPerStream = builder.maxReconnectsPerStream;
    this.channelCooldownNanos = builder.channelCooldownNanos;
    this.minCompletedStreamWaitNanos = builder.minCompletedStreamWaitNanos;
    this.stats = Preconditions.checkNotNull(builder.stats, "stats");
    this.ticker = Preconditions.checkNotNull(builder.ticker, "ticker");
  }

  static final class Builder {
    private final ReadRowsThroughputStats stats;
    private long windowNanos = DEFAULT_WINDOW_NANOS;
    private int minWindowResponses = DEFAULT_MIN_WINDOW_RESPONSES;
    private int minCompletedStreamResponses = DEFAULT_MIN_COMPLETED_STREAM_RESPONSES;
    private double minWaitFraction = DEFAULT_MIN_WAIT_FRACTION;
    private double slowBytesPerSecond = DEFAULT_SLOW_BYTES_PER_SECOND;
    private double relativeFactor = DEFAULT_RELATIVE_FACTOR;
    private int maxReconnectsPerStream = DEFAULT_MAX_RECONNECTS_PER_STREAM;
    private long channelCooldownNanos = DEFAULT_CHANNEL_COOLDOWN_NANOS;
    private long minCompletedStreamWaitNanos = DEFAULT_MIN_COMPLETED_STREAM_WAIT_NANOS;
    private Ticker ticker = Ticker.systemTicker();

    private Builder(ReadRowsThroughputStats stats) {
      this.stats = Preconditions.checkNotNull(stats, "stats");
    }

    Builder windowNanos(long windowNanos) {
      this.windowNanos = windowNanos;
      return this;
    }

    Builder minWindowResponses(int minWindowResponses) {
      this.minWindowResponses = minWindowResponses;
      return this;
    }

    Builder minCompletedStreamResponses(int minCompletedStreamResponses) {
      this.minCompletedStreamResponses = minCompletedStreamResponses;
      return this;
    }

    Builder minWaitFraction(double minWaitFraction) {
      this.minWaitFraction = minWaitFraction;
      return this;
    }

    Builder slowBytesPerSecond(double slowBytesPerSecond) {
      this.slowBytesPerSecond = slowBytesPerSecond;
      return this;
    }

    Builder relativeFactor(double relativeFactor) {
      this.relativeFactor = relativeFactor;
      return this;
    }

    Builder maxReconnectsPerStream(int maxReconnectsPerStream) {
      this.maxReconnectsPerStream = maxReconnectsPerStream;
      return this;
    }

    Builder channelCooldownNanos(long channelCooldownNanos) {
      this.channelCooldownNanos = channelCooldownNanos;
      return this;
    }

    Builder minCompletedStreamWaitNanos(long minCompletedStreamWaitNanos) {
      this.minCompletedStreamWaitNanos = minCompletedStreamWaitNanos;
      return this;
    }

    Builder ticker(Ticker ticker) {
      this.ticker = ticker;
      return this;
    }

    SlowStreamReconnectConfig build() {
      return new SlowStreamReconnectConfig(this);
    }
  }
}
