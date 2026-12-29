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

import static com.google.common.truth.Truth.assertThat;

import com.google.common.base.Ticker;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalDouble;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.junit.Test;

public class ReadRowsThroughputStatsTest {

  private static final String SESSION_A = "projects/p/locations/us/sessions/a";
  private static final String SESSION_B = "projects/p/locations/us/sessions/b";

  private static final class FakeTicker extends Ticker {
    private final AtomicLong nanos = new AtomicLong();

    @Override
    public long read() {
      return nanos.get();
    }

    void advanceSeconds(long seconds) {
      nanos.addAndGet(TimeUnit.SECONDS.toNanos(seconds));
    }

    void advanceNanos(long deltaNanos) {
      nanos.addAndGet(deltaNanos);
    }
  }

  @Test
  public void returnsNaNWhenNoPeersExistInSession() {
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    Object stream = new Object();

    assertThat(stats.medianExcluding(SESSION_A, stream)).isNaN();
    stats.recordActive(SESSION_A, stream, 100_000_000.0);
    // A stream is excluded from its own reference.
    assertThat(stats.medianExcluding(SESSION_A, stream)).isNaN();
  }

  @Test
  public void computesOddAndEvenMediansOverSameSessionPeersOnly() {
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    Object self = new Object();
    Object peer1 = new Object();
    Object peer2 = new Object();
    Object peer3 = new Object();
    Object otherSessionPeer = new Object();

    stats.recordActive(SESSION_A, self, 5_000_000.0);
    stats.recordActive(SESSION_A, peer1, 100_000_000.0);
    stats.recordActive(SESSION_B, otherSessionPeer, 900_000_000.0);

    // Other session does not affect session A.
    assertThat(stats.medianExcluding(SESSION_A, self)).isWithin(1e-6).of(100_000_000.0);
    assertThat(stats.medianExcluding(SESSION_B, otherSessionPeer)).isNaN();

    // Even count of peers (100M, 300M -> 200M).
    stats.recordActive(SESSION_A, peer2, 300_000_000.0);
    assertThat(stats.medianExcluding(SESSION_A, self)).isWithin(1e-6).of(200_000_000.0);

    // Odd count of peers (100M, 300M, 500M -> 300M).
    stats.recordActive(SESSION_A, peer3, 500_000_000.0);
    assertThat(stats.medianExcluding(SESSION_A, self)).isWithin(1e-6).of(300_000_000.0);
  }

  @Test
  public void retainsRecentlyFinishedStreamsUntilRetentionExpires() {
    FakeTicker ticker = new FakeTicker();
    long retentionNanos = TimeUnit.SECONDS.toNanos(120);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker,
            retentionNanos,
            /* maxSessions= */ 16,
            /* maxActivePerSession= */ 16,
            /* maxFinishedPerSession= */ 16,
            TimeUnit.MINUTES.toNanos(10));
    Object straggler = new Object();
    Object fastPeer1 = new Object();
    Object fastPeer2 = new Object();

    // fastPeer1 had an active window rate and finishes without a separate final rate.
    stats.recordActive(SESSION_A, fastPeer1, 200_000_000.0);
    stats.markFinished(SESSION_A, fastPeer1, OptionalDouble.empty());
    // fastPeer2 finished before completing a full window and supplies its final partial rate.
    stats.markFinished(SESSION_A, fastPeer2, OptionalDouble.of(400_000_000.0));

    assertThat(stats.medianExcluding(SESSION_A, straggler)).isWithin(1e-6).of(300_000_000.0);

    // Just before retention expires, both finished peers still count.
    ticker.advanceNanos(retentionNanos - 1);
    assertThat(stats.medianExcluding(SESSION_A, straggler)).isWithin(1e-6).of(300_000_000.0);

    // At retention expiry, finished samples are pruned.
    ticker.advanceNanos(1);
    assertThat(stats.medianExcluding(SESSION_A, straggler)).isNaN();
  }

  @Test
  public void markFinishedWithoutPriorRateOrFinalRateIsNoOp() {
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    Object activePeer = new Object();
    Object shortStream = new Object();
    // Ensure the session already exists, then finish a stream that never recorded any rate.
    stats.recordActive(SESSION_A, activePeer, 200_000_000.0);
    stats.markFinished(SESSION_A, shortStream, OptionalDouble.empty());

    assertThat(stats.medianExcluding(SESSION_A, activePeer)).isNaN();
  }

  @Test
  public void removeDropsActiveStreamWithoutRetainingFinishedSample() {
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    Object cancelledStream = new Object();
    Object other = new Object();

    stats.recordActive(SESSION_A, cancelledStream, 300_000_000.0);
    assertThat(stats.medianExcluding(SESSION_A, other)).isWithin(1e-6).of(300_000_000.0);

    stats.remove(SESSION_A, cancelledStream);
    assertThat(stats.medianExcluding(SESSION_A, other)).isNaN();
  }

  @Test
  public void ignoresInvalidThroughputValues() {
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    Object peer = new Object();
    Object other = new Object();

    stats.recordActive(SESSION_A, peer, 0.0);
    stats.recordActive(SESSION_A, peer, -10.0);
    stats.recordActive(SESSION_A, peer, Double.NaN);
    stats.recordActive(SESSION_A, peer, Double.POSITIVE_INFINITY);
    stats.markFinished(SESSION_A, peer, OptionalDouble.of(Double.NaN));
    stats.markFinished(SESSION_A, peer, OptionalDouble.of(-5.0));

    assertThat(stats.medianExcluding(SESSION_A, other)).isNaN();
  }

  @Test
  public void boundsSessionsActiveStreamsAndFinishedSamples() {
    FakeTicker ticker = new FakeTicker();
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker,
            TimeUnit.SECONDS.toNanos(120),
            /* maxSessions= */ 2,
            /* maxActivePerSession= */ 2,
            /* maxFinishedPerSession= */ 2,
            TimeUnit.MINUTES.toNanos(5));

    // Bounding finished samples keeps only the 2 newest values (300M, 500M -> median 400M).
    stats.markFinished(SESSION_A, new Object(), OptionalDouble.of(100_000_000.0));
    stats.markFinished(SESSION_A, new Object(), OptionalDouble.of(300_000_000.0));
    stats.markFinished(SESSION_A, new Object(), OptionalDouble.of(500_000_000.0));
    assertThat(stats.medianExcluding(SESSION_A, new Object())).isWithin(1e-6).of(400_000_000.0);

    // Bounding active streams evicts the oldest active key (10M evicted; 20M, 40M remain).
    stats.recordActive(SESSION_B, "s1", 10_000_000.0);
    stats.recordActive(SESSION_B, "s2", 20_000_000.0);
    stats.recordActive(SESSION_B, "s3", 40_000_000.0);
    assertThat(stats.medianExcluding(SESSION_B, "other")).isWithin(1e-6).of(30_000_000.0);

    // Bounding sessions caps total cached sessions.
    stats.recordActive("projects/p/locations/us/sessions/c", "s1", 50_000_000.0);
    assertThat(stats.sessionCount()).isAtMost(2L);

    // Idle sessions expire after sessionIdleTimeoutNanos.
    ticker.advanceSeconds(TimeUnit.MINUTES.toSeconds(6));
    assertThat(stats.sessionCount()).isEqualTo(0L);
  }

  @Test(timeout = 30_000)
  public void supportsConcurrentUpdatesAndReads() throws Exception {
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    int numThreads = 8;
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < numThreads; t++) {
        int id = t;
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  Object key = new Object();
                  for (int i = 1; i <= 1_000; i++) {
                    stats.recordActive(SESSION_A, key, (id + 1) * 10_000_000.0);
                    stats.medianExcluding(SESSION_A, key);
                    if (i % 100 == 0) {
                      stats.markFinished(SESSION_A, key, OptionalDouble.of(50_000_000.0));
                    }
                  }
                  stats.remove(SESSION_A, key);
                  return null;
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(20, TimeUnit.SECONDS);
      }
    } finally {
      executor.shutdownNow();
    }
    // Finished samples remain available after all active streams are removed.
    assertThat(stats.medianExcluding(SESSION_A, new Object())).isWithin(1e-6).of(50_000_000.0);
  }

  @Test(timeout = 30_000)
  public void concurrentMarkFinishedKeepsSampleTimestampsMonotonicUnderLock() throws Exception {
    long retentionNanos = TimeUnit.SECONDS.toNanos(60);
    AtomicLong clock = new AtomicLong(0);
    CountDownLatch thread1InMarkFinishedTicker = new CountDownLatch(1);
    CountDownLatch thread2Done = new CountDownLatch(1);
    AtomicBoolean pausedOnce = new AtomicBoolean(false);
    AtomicReference<Thread> thread2Ref = new AtomicReference<>();

    Ticker coordinatingTicker =
        new Ticker() {
          @Override
          public long read() {
            if (isCalledFromMarkFinished()) {
              long now = clock.getAndAdd(TimeUnit.SECONDS.toNanos(10));
              if (pausedOnce.compareAndSet(false, true)) {
                thread1InMarkFinishedTicker.countDown();
                // Wait until thread 2 either blocks on SessionStats's monitor (expected when
                // ticker.read() runs under the monitor) or finishes markFinished out of order.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (System.nanoTime() < deadline && thread2Done.getCount() > 0) {
                  Thread t2 = thread2Ref.get();
                  if (t2 != null && t2.getState() == Thread.State.BLOCKED) {
                    break;
                  }
                  LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                }
              }
              return now;
            }
            return clock.get();
          }

          private boolean isCalledFromMarkFinished() {
            StackTraceElement[] stack = Thread.currentThread().getStackTrace();
            for (int i = 0; i < stack.length - 1; i++) {
              if (stack[i].getClassName().equals(getClass().getName())
                  && "read".equals(stack[i].getMethodName())) {
                StackTraceElement caller = stack[i + 1];
                return "markFinished".equals(caller.getMethodName())
                    && caller.getClassName().startsWith(ReadRowsThroughputStats.class.getName());
              }
            }
            return false;
          }
        };

    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            coordinatingTicker,
            retentionNanos,
            /* maxSessions= */ 16,
            /* maxActivePerSession= */ 16,
            /* maxFinishedPerSession= */ 16,
            TimeUnit.MINUTES.toNanos(10));
    // Pre-create SESSION_A so concurrent markFinished calls contend only on SessionStats's monitor.
    Object warmup = new Object();
    stats.recordActive(SESSION_A, warmup, 1.0);
    stats.remove(SESSION_A, warmup);

    Thread thread1 =
        new Thread(
            () -> stats.markFinished(SESSION_A, new Object(), OptionalDouble.of(100_000_000.0)));
    thread1.setDaemon(true);
    Thread thread2 =
        new Thread(
            () -> {
              try {
                thread1InMarkFinishedTicker.await(5, TimeUnit.SECONDS);
                stats.markFinished(SESSION_A, new Object(), OptionalDouble.of(200_000_000.0));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              } finally {
                thread2Done.countDown();
              }
            });
    thread2.setDaemon(true);
    thread2Ref.set(thread2);
    thread2.start();
    thread1.start();
    thread1.join(5_000);
    thread2.join(5_000);
    assertThat(thread1.isAlive()).isFalse();
    assertThat(thread2.isAlive()).isFalse();

    // Advance so thread 1's sample (t = 0) has expired while thread 2's sample (t = 10 s) has not.
    clock.set(retentionNanos);
    assertThat(stats.medianExcluding(SESSION_A, new Object())).isWithin(1e-6).of(200_000_000.0);
  }
}
