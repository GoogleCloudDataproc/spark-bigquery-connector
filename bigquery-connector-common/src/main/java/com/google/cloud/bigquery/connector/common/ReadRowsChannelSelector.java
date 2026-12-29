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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Assigns ReadRows streams to the channels of a BigQueryReadClient's channel pool, picking the
 * channel with the fewest active streams.
 *
 * <p>Without a channel affinity, the gax channel pool assigns calls round-robin, regardless of how
 * many streams each channel is already serving. Since a ReadRows stream can stay open for a long
 * time, round-robin can place several concurrent streams on the same connection while other
 * connections are idle, and all of them then share that connection's throughput. Picking the least
 * loaded channel keeps concurrent streams on separate connections whenever the pool has enough
 * channels. Ties are broken by rotating the starting channel, so that equally loaded channels are
 * used evenly.
 *
 * <p>Slow channels can be placed on a temporary cooldown via {@link #putOnCooldown(int, long)}.
 * While a channel is cooling down, {@link #acquire()} and {@link #acquireExcluding(int)} avoid it
 * even if it has fewer active streams than other channels, falling back to plain least-loaded
 * selection if every eligible channel is cooling down.
 *
 * <p>This applies to long-lived streams regardless of the transport or of what makes a connection
 * slow (network path, proxy, or server), since it limits the number of streams that a single slow
 * connection can affect. It is only used when the {@code readRowsChannelSelection} option is {@link
 * ReadRowsChannelSelection#LEAST_LOADED}, which is experimental and off by default.
 *
 * <p>The returned channel index is meant to be passed as the channel affinity of the ReadRows call,
 * so the selector must be created with the same number of channels as the client's pool. If gax's
 * channel pool ever provides least-loaded selection itself, prefer it and remove this class.
 */
public class ReadRowsChannelSelector {
  private static final Logger log = LoggerFactory.getLogger(ReadRowsChannelSelector.class);
  private static final int NO_EXCLUDED_CHANNEL = -1;
  private static final String CHANNEL_PARAM = "channel";

  private final int[] activeStreams;
  private final boolean[] inCooldown;
  private final long[] cooldownUntilNanos;
  private final Ticker ticker;
  private int nextStart = 0;

  /** Creates a selector for a channel pool with {@code numChannels} channels. */
  public ReadRowsChannelSelector(int numChannels) {
    this(numChannels, Ticker.systemTicker());
  }

  @VisibleForTesting
  ReadRowsChannelSelector(int numChannels, Ticker ticker) {
    Preconditions.checkArgument(
        numChannels > 0, "numChannels must be positive. Received: %s", numChannels);
    this.activeStreams = new int[numChannels];
    this.inCooldown = new boolean[numChannels];
    this.cooldownUntilNanos = new long[numChannels];
    this.ticker = Preconditions.checkNotNull(ticker, "ticker");
  }

  /**
   * Returns the channel with the fewest active streams, and counts a new active stream on it.
   * Channels currently on cooldown are skipped unless every channel is cooling down, in which case
   * selection falls back to plain least-loaded. Each call must be paired with a call to {@link
   * #release(int)} once the stream ends.
   */
  public synchronized int acquire() {
    return acquireInternal(NO_EXCLUDED_CHANNEL);
  }

  /**
   * Like {@link #acquire()}, but never returns {@code excluded} unless it is the only channel in
   * the pool. Used to move a stream off its current connection on reconnect.
   */
  public synchronized int acquireExcluding(int excluded) {
    Preconditions.checkElementIndex(excluded, activeStreams.length, "excluded");
    return acquireInternal(excluded);
  }

  private int acquireInternal(int excluded) {
    int numChannels = activeStreams.length;
    long now = ticker.read();
    int preferred = -1;
    int fallback = -1;
    for (int i = 0; i < numChannels; i++) {
      int candidate = (nextStart + i) % numChannels;
      if (candidate == excluded && numChannels > 1) {
        continue;
      }
      if (!isCoolingDown(candidate, now)
          && (preferred == -1 || activeStreams[candidate] < activeStreams[preferred])) {
        preferred = candidate;
      }
      if (fallback == -1 || activeStreams[candidate] < activeStreams[fallback]) {
        fallback = candidate;
      }
    }
    int selected = preferred == -1 ? fallback : preferred;
    activeStreams[selected]++;
    nextStart = (selected + 1) % numChannels;
    return selected;
  }

  /**
   * Marks {@code channel} as cooling down for {@code durationNanos}. While cooling down, {@link
   * #acquire()} and {@link #acquireExcluding(int)} avoid this channel unless every eligible channel
   * is cooling down. Does not shorten an existing longer cooldown on the same channel.
   */
  public synchronized void putOnCooldown(int channel, long durationNanos) {
    Preconditions.checkElementIndex(channel, activeStreams.length, CHANNEL_PARAM);
    Preconditions.checkArgument(
        durationNanos >= 0, "durationNanos must be non-negative. Received: %s", durationNanos);
    if (durationNanos == 0) {
      return;
    }
    long now = ticker.read();
    long expiry = now + durationNanos;
    if (!isCoolingDown(channel, now) || expiry - cooldownUntilNanos[channel] > 0) {
      cooldownUntilNanos[channel] = expiry;
      inCooldown[channel] = true;
      log.debug(
          "Putting ReadRows channel {} on cooldown for {} ms",
          channel,
          TimeUnit.NANOSECONDS.toMillis(durationNanos));
    }
  }

  /** Counts one fewer active stream on the given channel, previously returned by acquire(). */
  public synchronized void release(int channel) {
    Preconditions.checkElementIndex(channel, activeStreams.length, CHANNEL_PARAM);
    if (activeStreams[channel] > 0) {
      activeStreams[channel]--;
    } else {
      log.warn("Released channel {} which has no active ReadRows streams", channel);
    }
  }

  public int getNumChannels() {
    return activeStreams.length;
  }

  private boolean isCoolingDown(int channel, long now) {
    if (!inCooldown[channel]) {
      return false;
    }
    if (cooldownUntilNanos[channel] - now > 0) {
      return true;
    }
    inCooldown[channel] = false;
    return false;
  }

  @VisibleForTesting
  synchronized boolean isCoolingDown(int channel) {
    Preconditions.checkElementIndex(channel, activeStreams.length, CHANNEL_PARAM);
    return isCoolingDown(channel, ticker.read());
  }

  @VisibleForTesting
  synchronized int[] getActiveStreams() {
    return activeStreams.clone();
  }
}
