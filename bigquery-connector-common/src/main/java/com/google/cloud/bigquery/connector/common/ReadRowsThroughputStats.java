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
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Tracks the latest measured server-side throughput (bytes per second of wait time) of ReadRows
 * streams, grouped by read session, so a stream can compare its rate against peers of the same
 * session in the same JVM.
 *
 * <p>Grouping by read session prevents a naturally slower read (such as one with a selective
 * filter) from being compared against an unrelated fast read running on the same executor.
 * Retaining streams that finished recently allows late stragglers to compare against peers that
 * have already completed.
 *
 * <p>Thread-safe and bounded in both number of tracked sessions and entries per session.
 */
final class ReadRowsThroughputStats {

  static final long DEFAULT_FINISHED_RETENTION_NANOS = TimeUnit.SECONDS.toNanos(120);
  static final int DEFAULT_MAX_SESSIONS = 128;
  static final int DEFAULT_MAX_ACTIVE_STREAMS_PER_SESSION = 1024;
  static final int DEFAULT_MAX_FINISHED_SAMPLES_PER_SESSION = 64;
  static final long DEFAULT_SESSION_IDLE_TIMEOUT_NANOS = TimeUnit.MINUTES.toNanos(10);

  private final Cache<String, SessionStats> sessions;
  private final Ticker ticker;
  private final long finishedRetentionNanos;
  private final int maxActivePerSession;
  private final int maxFinishedPerSession;

  ReadRowsThroughputStats() {
    this(
        Ticker.systemTicker(),
        DEFAULT_FINISHED_RETENTION_NANOS,
        DEFAULT_MAX_SESSIONS,
        DEFAULT_MAX_ACTIVE_STREAMS_PER_SESSION,
        DEFAULT_MAX_FINISHED_SAMPLES_PER_SESSION,
        DEFAULT_SESSION_IDLE_TIMEOUT_NANOS);
  }

  @VisibleForTesting
  ReadRowsThroughputStats(
      Ticker ticker,
      long finishedRetentionNanos,
      int maxSessions,
      int maxActivePerSession,
      int maxFinishedPerSession,
      long sessionIdleTimeoutNanos) {
    this.ticker = Preconditions.checkNotNull(ticker, "ticker");
    Preconditions.checkArgument(
        finishedRetentionNanos >= 0, "finishedRetentionNanos must be non-negative");
    Preconditions.checkArgument(maxSessions > 0, "maxSessions must be positive");
    Preconditions.checkArgument(maxActivePerSession > 0, "maxActivePerSession must be positive");
    Preconditions.checkArgument(
        maxFinishedPerSession > 0, "maxFinishedPerSession must be positive");
    Preconditions.checkArgument(
        sessionIdleTimeoutNanos > 0, "sessionIdleTimeoutNanos must be positive");
    this.finishedRetentionNanos = finishedRetentionNanos;
    this.maxActivePerSession = maxActivePerSession;
    this.maxFinishedPerSession = maxFinishedPerSession;
    this.sessions =
        CacheBuilder.newBuilder()
            .maximumSize(maxSessions)
            .expireAfterAccess(sessionIdleTimeoutNanos, TimeUnit.NANOSECONDS)
            .ticker(ticker)
            .build();
  }

  /** Records the latest window throughput of an active stream in {@code sessionId}. */
  void recordActive(String sessionId, Object streamKey, double bytesPerSecond) {
    if (sessionId == null
        || streamKey == null
        || !Double.isFinite(bytesPerSecond)
        || bytesPerSecond <= 0) {
      return;
    }
    getOrCreateSession(sessionId).recordActive(streamKey, bytesPerSecond);
  }

  /**
   * Marks {@code streamKey} as finished and retains its rate for peer comparisons until {@code
   * finishedRetentionNanos} elapses. Uses {@code finalWindowRate} when present and valid; otherwise
   * retains the stream's most recently recorded active rate, if any.
   */
  void markFinished(String sessionId, Object streamKey, OptionalDouble finalWindowRate) {
    if (sessionId == null || streamKey == null) {
      return;
    }
    boolean hasValidFinalRate =
        finalWindowRate.isPresent()
            && Double.isFinite(finalWindowRate.getAsDouble())
            && finalWindowRate.getAsDouble() > 0;
    SessionStats session =
        hasValidFinalRate ? getOrCreateSession(sessionId) : sessions.getIfPresent(sessionId);
    if (session != null) {
      session.markFinished(
          streamKey,
          hasValidFinalRate
              ? OptionalDouble.of(finalWindowRate.getAsDouble())
              : OptionalDouble.empty(),
          ticker.read());
    }
  }

  /** Removes an active stream without retaining it as a recently finished sample. */
  void remove(String sessionId, Object streamKey) {
    if (sessionId == null || streamKey == null) {
      return;
    }
    SessionStats session = sessions.getIfPresent(sessionId);
    if (session != null) {
      session.remove(streamKey);
    }
  }

  /**
   * Returns the median throughput (bytes/s) of other active and recently finished streams in {@code
   * sessionId}, or {@code Double.NaN} if there are no peers to compare against.
   */
  double medianExcluding(String sessionId, Object streamKey) {
    if (sessionId == null) {
      return Double.NaN;
    }
    SessionStats session = sessions.getIfPresent(sessionId);
    if (session == null) {
      return Double.NaN;
    }
    return session.medianExcluding(streamKey, ticker.read());
  }

  @VisibleForTesting
  long sessionCount() {
    sessions.cleanUp();
    return sessions.size();
  }

  private SessionStats getOrCreateSession(String sessionId) {
    try {
      return sessions.get(sessionId, SessionStats::new);
    } catch (ExecutionException e) {
      throw new IllegalStateException(e.getCause());
    }
  }

  private static final class FinishedSample {
    final double bytesPerSecond;
    final long finishedAtNanos;

    FinishedSample(double bytesPerSecond, long finishedAtNanos) {
      this.bytesPerSecond = bytesPerSecond;
      this.finishedAtNanos = finishedAtNanos;
    }
  }

  private final class SessionStats {
    private final Map<Object, Double> activeRates = new LinkedHashMap<>();
    private final ArrayDeque<FinishedSample> finishedSamples = new ArrayDeque<>();

    synchronized void recordActive(Object streamKey, double bytesPerSecond) {
      if (!activeRates.containsKey(streamKey) && activeRates.size() >= maxActivePerSession) {
        Iterator<Object> oldest = activeRates.keySet().iterator();
        if (oldest.hasNext()) {
          oldest.next();
          oldest.remove();
        }
      }
      activeRates.put(streamKey, bytesPerSecond);
    }

    synchronized void markFinished(
        Object streamKey, OptionalDouble finalWindowRate, long nowNanos) {
      Double previousRate = activeRates.remove(streamKey);
      Double rateToRetain =
          finalWindowRate.isPresent()
              ? Double.valueOf(finalWindowRate.getAsDouble())
              : previousRate;
      if (rateToRetain == null || finishedRetentionNanos == 0) {
        return;
      }
      pruneExpiredFinished(nowNanos);
      while (finishedSamples.size() >= maxFinishedPerSession) {
        finishedSamples.removeFirst();
      }
      finishedSamples.addLast(new FinishedSample(rateToRetain, nowNanos));
    }

    synchronized void remove(Object streamKey) {
      activeRates.remove(streamKey);
    }

    synchronized double medianExcluding(Object streamKey, long nowNanos) {
      pruneExpiredFinished(nowNanos);
      List<Double> samples = new ArrayList<>(activeRates.size() + finishedSamples.size());
      for (Map.Entry<Object, Double> entry : activeRates.entrySet()) {
        if (!entry.getKey().equals(streamKey)) {
          samples.add(entry.getValue());
        }
      }
      for (FinishedSample sample : finishedSamples) {
        samples.add(sample.bytesPerSecond);
      }
      if (samples.isEmpty()) {
        return Double.NaN;
      }
      Collections.sort(samples);
      int mid = samples.size() / 2;
      if (samples.size() % 2 == 1) {
        return samples.get(mid);
      }
      return (samples.get(mid - 1) + samples.get(mid)) / 2.0;
    }

    private void pruneExpiredFinished(long nowNanos) {
      while (!finishedSamples.isEmpty()
          && nowNanos - finishedSamples.peekFirst().finishedAtNanos >= finishedRetentionNanos) {
        finishedSamples.removeFirst();
      }
    }
  }
}
