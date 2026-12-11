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

import com.google.api.gax.core.BackgroundResource;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class ClientCacheTest {

  private static final long IDLE_TIMEOUT_MINUTES = 60;

  private final FakeTicker ticker = new FakeTicker();

  private ClientCache<String, FakeClient> newCache(int maximumSize) {
    return new ClientCache<>(
        maximumSize,
        IDLE_TIMEOUT_MINUTES,
        TimeUnit.MINUTES,
        ticker,
        client -> client,
        client -> client.resources);
  }

  @Test
  public void testReturnsTheCachedClientOfAKey() {
    ClientCache<String, FakeClient> cache = newCache(10);

    FakeClient client = cache.get("a", FakeClient::new);

    assertThat(cache.get("a", FakeClient::new)).isSameInstanceAs(client);
    assertThat(cache.get("b", FakeClient::new)).isNotSameInstanceAs(client);
  }

  @Test
  public void testConcurrentRequestsForAKeyCreateASingleClient() throws Exception {
    ClientCache<String, FakeClient> cache = newCache(10);
    AtomicInteger createdClients = new AtomicInteger();
    int threads = 16;
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    try {
      List<Future<FakeClient>> futures = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  return cache.get(
                      "a",
                      () -> {
                        createdClients.incrementAndGet();
                        // Gives the other threads time to request the same key
                        Uninterruptibles.sleepUninterruptibly(50, TimeUnit.MILLISECONDS);
                        return new FakeClient();
                      });
                }));
      }
      start.countDown();
      Set<FakeClient> clients = Sets.newIdentityHashSet();
      for (Future<FakeClient> future : futures) {
        clients.add(future.get(30, TimeUnit.SECONDS));
      }

      assertThat(clients).hasSize(1);
      assertThat(createdClients.get()).isEqualTo(1);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testCachedClientsAreBounded() {
    ClientCache<String, FakeClient> cache = newCache(3);

    List<FakeClient> clients = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      clients.add(cache.get("client-" + i, FakeClient::new));
    }
    cache.cleanUp();

    assertThat(cache.size()).isAtMost(3);
    // The evicted clients are retired rather than shut down, as they are all still referenced
    assertThat(cache.retiredClientCount()).isEqualTo(10 - cache.size());
    for (FakeClient client : clients) {
      assertThat(client.resources.isShutdown()).isFalse();
    }
  }

  @Test
  public void testEvictedClientIsNotShutDownWhileReferenced() {
    ClientCache<String, FakeClient> cache = newCache(1);
    // For example a client that still serves a ReadRows stream, or a writer that commits later
    FakeClient inUse = cache.get("a", FakeClient::new);

    cache.get("b", FakeClient::new);
    cache.cleanUp();

    assertThat(inUse.resources.isShutdown()).isFalse();
    assertThat(cache.retiredClientCount()).isEqualTo(1);
    // New requests get a new client
    FakeClient replacement = cache.get("a", FakeClient::new);
    assertThat(replacement).isNotSameInstanceAs(inUse);
    assertThat(inUse.resources.isShutdown()).isFalse();
  }

  @Test
  public void testEvictedClientIsShutDownOnceUnreachable() throws Exception {
    ClientCache<String, FakeClient> cache = newCache(1);
    FakeResources evictedResources = getResourcesOfNewClient(cache, "a");

    cache.get("b", FakeClient::new);
    assertThat(cache.retiredClientCount()).isEqualTo(1);

    awaitShutdown(cache, evictedResources);
    assertThat(evictedResources.shutdownCalls.get()).isEqualTo(1);
    assertThat(cache.retiredClientCount()).isEqualTo(0);
  }

  @Test
  public void testIdleClientIsEvictedButNotShutDownWhileReferenced() {
    ClientCache<String, FakeClient> cache = newCache(10);
    FakeClient client = cache.get("a", FakeClient::new);

    ticker.advance(IDLE_TIMEOUT_MINUTES - 1, TimeUnit.MINUTES);
    // Requesting a client resets its idle time
    assertThat(cache.get("a", FakeClient::new)).isSameInstanceAs(client);
    ticker.advance(IDLE_TIMEOUT_MINUTES - 1, TimeUnit.MINUTES);
    assertThat(cache.get("a", FakeClient::new)).isSameInstanceAs(client);

    ticker.advance(IDLE_TIMEOUT_MINUTES + 1, TimeUnit.MINUTES);
    FakeClient replacement = cache.get("a", FakeClient::new);

    assertThat(replacement).isNotSameInstanceAs(client);
    assertThat(client.resources.isShutdown()).isFalse();
    assertThat(cache.retiredClientCount()).isEqualTo(1);
  }

  @Test
  public void testShutdownAllShutsDownCachedAndRetiredClients() {
    ClientCache<String, FakeClient> cache = newCache(1);
    FakeClient retired = cache.get("a", FakeClient::new);
    FakeClient cached = cache.get("b", FakeClient::new);

    cache.shutdownAll();
    cache.cleanUp();

    assertThat(retired.resources.shutdownCalls.get()).isEqualTo(1);
    assertThat(cached.resources.shutdownCalls.get()).isEqualTo(1);
    assertThat(cache.size()).isEqualTo(0);
    assertThat(cache.retiredClientCount()).isEqualTo(0);
  }

  @Test
  public void testClientAlreadyShutDownIsNotRetired() {
    ClientCache<String, FakeClient> cache = newCache(1);
    FakeClient client = cache.get("a", FakeClient::new);
    client.resources.shutdown();

    cache.invalidateAll();

    assertThat(cache.retiredClientCount()).isEqualTo(0);
    assertThat(client.resources.shutdownCalls.get()).isEqualTo(1);
  }

  @Test
  public void testCachedClientShutDownByACallerIsReplaced() {
    ClientCache<String, FakeClient> cache = newCache(10);
    FakeClient client = cache.get("a", FakeClient::new);
    client.resources.shutdown();

    FakeClient replacement = cache.get("a", FakeClient::new);

    assertThat(replacement).isNotSameInstanceAs(client);
    assertThat(replacement.resources.isShutdown()).isFalse();
    assertThat(cache.get("a", FakeClient::new)).isSameInstanceAs(replacement);
    assertThat(cache.retiredClientCount()).isEqualTo(0);
    assertThat(client.resources.shutdownCalls.get()).isEqualTo(1);
  }

  @Test
  public void testLoaderExceptionIsPropagatedAndNothingIsCached() {
    ClientCache<String, FakeClient> cache = newCache(1);
    UncheckedIOException failure = new UncheckedIOException(new IOException("cannot connect"));

    UncheckedIOException thrown =
        assertThrows(
            UncheckedIOException.class,
            () ->
                cache.get(
                    "a",
                    () -> {
                      throw failure;
                    }));

    assertThat(thrown).isSameInstanceAs(failure);
    assertThat(cache.size()).isEqualTo(0);
    assertThat(cache.get("a", FakeClient::new)).isNotNull();
  }

  // Returns only the resources, so that no reference to the client remains in the caller's frame
  private static FakeResources getResourcesOfNewClient(
      ClientCache<String, FakeClient> cache, String key) {
    return cache.get(key, FakeClient::new).resources;
  }

  static void awaitShutdown(ClientCache<?, ?> cache, BackgroundResource resources)
      throws InterruptedException {
    // The client is shut down once the garbage collector finds it unreachable
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!resources.isShutdown() && System.nanoTime() < deadline) {
      System.gc();
      Thread.sleep(10);
      cache.cleanUp();
    }
    assertThat(resources.isShutdown()).isTrue();
  }

  private static final class FakeClient {
    // Like a client's stub, the resources do not reference the client
    final FakeResources resources = new FakeResources();
  }

  private static final class FakeResources implements BackgroundResource {
    final AtomicInteger shutdownCalls = new AtomicInteger();

    @Override
    public void shutdown() {
      shutdownCalls.incrementAndGet();
    }

    @Override
    public boolean isShutdown() {
      return shutdownCalls.get() > 0;
    }

    @Override
    public boolean isTerminated() {
      return isShutdown();
    }

    @Override
    public void shutdownNow() {
      shutdown();
    }

    @Override
    public boolean awaitTermination(long duration, TimeUnit unit) {
      return isShutdown();
    }

    @Override
    public void close() {
      shutdown();
    }
  }
}
