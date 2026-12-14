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
import static org.junit.Assert.assertThrows;

import com.google.common.base.Ticker;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Test;

public class ReadRowsChannelSelectorTest {

  private static final long COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(60);

  private static final class FakeTicker extends Ticker {
    private final AtomicLong nanos;

    FakeTicker(long initialNanos) {
      this.nanos = new AtomicLong(initialNanos);
    }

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
  public void rejectsNonPositiveNumberOfChannels() {
    assertThrows(IllegalArgumentException.class, () -> new ReadRowsChannelSelector(0));
  }

  @Test
  public void spreadsStreamsOverIdleChannels() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3);

    assertThat(selector.acquire()).isEqualTo(0);
    assertThat(selector.acquire()).isEqualTo(1);
    assertThat(selector.acquire()).isEqualTo(2);
    assertThat(selector.getActiveStreams()).asList().containsExactly(1, 1, 1).inOrder();
  }

  @Test
  public void picksTheLeastLoadedChannel() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3);
    int longRunning = selector.acquire();

    // Short streams start and end while the first one is still active: none of them shares its
    // channel, unlike with round-robin, where every third stream would.
    for (int i = 0; i < 10; i++) {
      int channel = selector.acquire();
      assertThat(channel).isNotEqualTo(longRunning);
      selector.release(channel);
    }
    assertThat(selector.getActiveStreams()[longRunning]).isEqualTo(1);
  }

  @Test
  public void rotatesBetweenEquallyLoadedChannels() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3);
    List<Integer> channels = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      int channel = selector.acquire();
      channels.add(channel);
      selector.release(channel);
    }

    assertThat(channels).containsExactly(0, 1, 2, 0, 1, 2).inOrder();
  }

  @Test
  public void sharesChannelsEvenlyWhenThereAreMoreStreamsThanChannels() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3);
    for (int i = 0; i < 7; i++) {
      selector.acquire();
    }

    assertThat(selector.getActiveStreams()).asList().containsExactly(3, 2, 2).inOrder();
  }

  @Test
  public void releaseOfAnIdleChannelKeepsTheCountAtZero() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(2);
    selector.release(1);

    assertThat(selector.getActiveStreams()).asList().containsExactly(0, 0).inOrder();
  }

  @Test
  public void rejectsReleaseOfAnUnknownChannel() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(2);

    assertThrows(IndexOutOfBoundsException.class, () -> selector.release(2));
    assertThrows(IndexOutOfBoundsException.class, () -> selector.release(-1));
  }

  @Test
  public void keepsCountsConsistentUnderConcurrentUse() throws Exception {
    int numChannels = 4;
    int numThreads = 8;
    int iterationsPerThread = 10_000;
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(numChannels);
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < numThreads; t++) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  for (int i = 0; i < iterationsPerThread; i++) {
                    int channel = selector.acquire();
                    assertThat(channel).isAtLeast(0);
                    assertThat(channel).isLessThan(numChannels);
                    selector.release(channel);
                  }
                  return null;
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
    } finally {
      executor.shutdownNow();
    }

    assertThat(selector.getActiveStreams()).asList().containsExactly(0, 0, 0, 0);
  }

  @Test
  public void concurrentStreamsGetSeparateChannelsWhenThePoolIsLargeEnough() throws Exception {
    int numChannels = 8;
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(numChannels);
    ExecutorService executor = Executors.newFixedThreadPool(numChannels);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<Integer>> futures = new ArrayList<>();
      for (int t = 0; t < numChannels; t++) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  return selector.acquire();
                }));
      }
      start.countDown();
      List<Integer> channels = new ArrayList<>();
      for (Future<Integer> future : futures) {
        channels.add(future.get(30, TimeUnit.SECONDS));
      }

      assertThat(channels).containsExactly(0, 1, 2, 3, 4, 5, 6, 7);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void acquireExcludingAvoidsExcludedChannelEvenWhenItIsIdle() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3);
    // Channels 0 and 1 each have an active stream; channel 2 is idle.
    assertThat(selector.acquire()).isEqualTo(0);
    assertThat(selector.acquire()).isEqualTo(1);

    int selected = selector.acquireExcluding(2);

    assertThat(selected).isNotEqualTo(2);
    assertThat(selector.getActiveStreams()[2]).isEqualTo(0);
    assertThat(selector.getActiveStreams()[selected]).isEqualTo(2);
  }

  @Test
  public void acquireExcludingReturnsTheOnlyChannelInASingleChannelPool() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(1);

    assertThat(selector.acquireExcluding(0)).isEqualTo(0);
    assertThat(selector.getActiveStreams()).asList().containsExactly(1);
  }

  @Test
  public void acquireExcludingRejectsUnknownChannel() {
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(2);

    assertThrows(IndexOutOfBoundsException.class, () -> selector.acquireExcluding(-1));
    assertThrows(IndexOutOfBoundsException.class, () -> selector.acquireExcluding(2));
  }

  @Test
  public void cooldownAvoidsChannelUntilExpiry() {
    FakeTicker ticker = new FakeTicker(-1_000_000L);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3, ticker);
    // Channel 0 and 1 each have an active stream; channel 2 is idle but on cooldown.
    assertThat(selector.acquire()).isEqualTo(0);
    assertThat(selector.acquire()).isEqualTo(1);
    selector.putOnCooldown(2, COOLDOWN_NANOS);
    assertThat(selector.isCoolingDown(2)).isTrue();

    // Even though channel 2 has 0 active streams, acquire() avoids it while cooling down.
    for (int i = 0; i < 6; i++) {
      int ch = selector.acquire();
      assertThat(ch).isNotEqualTo(2);
      selector.release(ch);
    }
    // Just before expiry, channel 2 is still avoided.
    ticker.advanceNanos(COOLDOWN_NANOS - 1);
    assertThat(selector.isCoolingDown(2)).isTrue();
    int beforeExpiry = selector.acquire();
    assertThat(beforeExpiry).isNotEqualTo(2);
    selector.release(beforeExpiry);

    // At expiry, channel 2 is eligible again and wins because it has 0 active streams.
    ticker.advanceNanos(1);
    assertThat(selector.isCoolingDown(2)).isFalse();
    assertThat(selector.acquire()).isEqualTo(2);
  }

  @Test
  public void cooldownFallsBackToPlainLeastLoadedWhenAllChannelsAreCoolingDown() {
    FakeTicker ticker = new FakeTicker(0);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3, ticker);
    // Active counts: ch 0 -> 2, ch 1 -> 0, ch 2 -> 1. All cooling down.
    assertThat(selector.acquire()).isEqualTo(0);
    assertThat(selector.acquire()).isEqualTo(1);
    assertThat(selector.acquire()).isEqualTo(2);
    assertThat(selector.acquire()).isEqualTo(0);
    selector.release(1);
    assertThat(selector.getActiveStreams()).asList().containsExactly(2, 0, 1).inOrder();

    selector.putOnCooldown(0, COOLDOWN_NANOS);
    selector.putOnCooldown(1, COOLDOWN_NANOS);
    selector.putOnCooldown(2, COOLDOWN_NANOS);

    // Every channel is cooling down, so acquire() falls back to channel 1 (0 active streams).
    assertThat(selector.acquire()).isEqualTo(1);
  }

  @Test
  public void acquireExcludingStillExcludesWhenAllChannelsAreCoolingDown() {
    FakeTicker ticker = new FakeTicker(0);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(3, ticker);
    // Active counts: ch 0 -> 0, ch 1 -> 2, ch 2 -> 1. All cooling down.
    assertThat(selector.acquire()).isEqualTo(0);
    assertThat(selector.acquire()).isEqualTo(1);
    assertThat(selector.acquire()).isEqualTo(2);
    assertThat(selector.acquire()).isEqualTo(0);
    assertThat(selector.acquire()).isEqualTo(1);
    selector.release(0);
    selector.release(0);
    assertThat(selector.getActiveStreams()).asList().containsExactly(0, 2, 1).inOrder();

    selector.putOnCooldown(0, COOLDOWN_NANOS);
    selector.putOnCooldown(1, COOLDOWN_NANOS);
    selector.putOnCooldown(2, COOLDOWN_NANOS);

    // Excluding ch 0 picks ch 2 (least loaded among remaining cooling channels).
    assertThat(selector.acquireExcluding(0)).isEqualTo(2);
  }

  @Test
  public void shorterCooldownDoesNotShortenExistingLongerCooldown() {
    FakeTicker ticker = new FakeTicker(0);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(2, ticker);
    selector.putOnCooldown(0, TimeUnit.SECONDS.toNanos(60));
    selector.putOnCooldown(0, TimeUnit.SECONDS.toNanos(10));

    ticker.advanceSeconds(30);
    assertThat(selector.isCoolingDown(0)).isTrue();
    // Channel 0 is still cooling down after 30 s, so channel 1 is chosen.
    assertThat(selector.acquire()).isEqualTo(1);

    ticker.advanceSeconds(30);
    assertThat(selector.isCoolingDown(0)).isFalse();
  }

  @Test
  public void zeroCooldownIsANoOpAndInvalidArgumentsAreRejected() {
    FakeTicker ticker = new FakeTicker(0);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(2, ticker);
    selector.putOnCooldown(0, 0);
    assertThat(selector.isCoolingDown(0)).isFalse();

    assertThrows(IllegalArgumentException.class, () -> selector.putOnCooldown(0, -1));
    assertThrows(IndexOutOfBoundsException.class, () -> selector.putOnCooldown(-1, COOLDOWN_NANOS));
    assertThrows(IndexOutOfBoundsException.class, () -> selector.putOnCooldown(2, COOLDOWN_NANOS));
  }
}
