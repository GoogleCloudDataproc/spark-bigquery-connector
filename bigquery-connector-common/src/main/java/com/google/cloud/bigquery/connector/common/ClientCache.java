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

import com.google.api.gax.core.BackgroundResource;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalNotification;
import com.google.common.util.concurrent.ExecutionError;
import com.google.common.util.concurrent.UncheckedExecutionException;
import java.lang.ref.PhantomReference;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A bounded cache of gRPC clients that are shared by the callers of {@link BigQueryClientFactory}.
 *
 * <p>Clients are evicted when the cache exceeds its maximum size, or when they have not been
 * requested for the idle timeout. Callers never close the clients they get, and may keep using one
 * after it was evicted, for example to read the rest of a stream, to retry a call or to commit the
 * streams of a write. An evicted client is therefore not shut down right away: it is retired, and
 * shut down only once no caller references it anymore, which is detected with a phantom reference
 * to the client after it has been garbage collected. Retired clients are checked each time the
 * cache is used, and the remaining ones are shut down by {@link #shutdownAll()}, which is called
 * when the JVM shuts down.
 *
 * <p>The trade-off is that the resources of an evicted client are released after it becomes
 * unreachable and the garbage collector notices it, rather than at the time of eviction. In
 * exchange, eviction can never break work that is still using the client, whatever the cache limits
 * are.
 *
 * @param <K> the type of the keys
 * @param <V> the type of the cached values, which hold a client
 */
final class ClientCache<K, V> {

  private static final Logger log = LoggerFactory.getLogger(ClientCache.class);

  private final Cache<K, V> cache;
  // The object that callers hold while they use the client of a cached value, typically the
  // client itself. A retired client is shut down once this object is unreachable.
  private final Function<? super V, ?> referent;
  // The resources to shut down, typically the client's stub. They must not reference the referent.
  private final Function<? super V, ? extends BackgroundResource> resources;
  private final ReferenceQueue<Object> unreachableClients = new ReferenceQueue<>();
  private final Set<RetiredClient> retiredClients = ConcurrentHashMap.newKeySet();

  /**
   * @param maximumSize the maximum number of cached clients
   * @param idleTimeout the time after which a client that has not been requested is evicted
   * @param unit the unit of {@code idleTimeout}
   * @param ticker the time source of the idle timeout
   * @param referent returns the object that callers hold while they use the client of a value
   * @param resources returns the resources to shut down once that object is unreachable
   */
  ClientCache(
      long maximumSize,
      long idleTimeout,
      TimeUnit unit,
      Ticker ticker,
      Function<? super V, ?> referent,
      Function<? super V, ? extends BackgroundResource> resources) {
    this.referent = checkNotNull(referent, "referent");
    this.resources = checkNotNull(resources, "resources");
    this.cache =
        CacheBuilder.newBuilder()
            .maximumSize(maximumSize)
            .expireAfterAccess(idleTimeout, unit)
            .ticker(ticker)
            .removalListener((RemovalNotification<K, V> removed) -> retire(removed.getValue()))
            .build();
  }

  /**
   * Returns the value cached for {@code key}, creating it with {@code loader} if needed. Concurrent
   * calls with the same key create a single value. Exceptions thrown by the loader are propagated
   * as is, and nothing is cached in that case. A cached client that was shut down, which callers
   * are not expected to do, is replaced.
   */
  V get(K key, Supplier<? extends V> loader) {
    checkNotNull(loader, "loader");
    shutDownUnreachableClients();
    V value = getOrLoad(key, loader);
    if (resources.apply(value).isShutdown()) {
      cache.asMap().remove(key, value);
      value = getOrLoad(key, loader);
    }
    return value;
  }

  private V getOrLoad(K key, Supplier<? extends V> loader) {
    try {
      return cache.get(key, loader::get);
    } catch (UncheckedExecutionException | ExecutionError e) {
      if (e.getCause() != null) {
        Throwables.throwIfUnchecked(e.getCause());
      }
      throw e;
    } catch (ExecutionException e) {
      // The loader does not throw checked exceptions
      throw new IllegalStateException(e.getCause());
    }
  }

  /**
   * Shuts down all the clients, whether cached or retired, including those that are still in use.
   * Meant to be called when the JVM shuts down.
   */
  void shutdownAll() {
    cache.invalidateAll();
    for (RetiredClient client : new ArrayList<>(retiredClients)) {
      if (retiredClients.remove(client)) {
        client.shutdown();
      }
    }
  }

  @VisibleForTesting
  void invalidateAll() {
    cache.invalidateAll();
  }

  @VisibleForTesting
  void cleanUp() {
    cache.cleanUp();
    shutDownUnreachableClients();
  }

  @VisibleForTesting
  long size() {
    return cache.size();
  }

  @VisibleForTesting
  int retiredClientCount() {
    return retiredClients.size();
  }

  private void retire(V value) {
    if (value == null) {
      return;
    }
    BackgroundResource clientResources = resources.apply(value);
    if (clientResources.isShutdown()) {
      return;
    }
    retiredClients.add(
        new RetiredClient(referent.apply(value), clientResources, unreachableClients));
  }

  private void shutDownUnreachableClients() {
    Reference<?> reference;
    while ((reference = unreachableClients.poll()) != null) {
      RetiredClient client = (RetiredClient) reference;
      if (retiredClients.remove(client)) {
        client.shutdown();
      }
    }
  }

  /**
   * A client that was evicted from the cache. Its referent is enqueued once no caller references
   * the client anymore, and its resources are kept until they are shut down.
   */
  private static final class RetiredClient extends PhantomReference<Object> {

    private final BackgroundResource resources;

    RetiredClient(Object referent, BackgroundResource resources, ReferenceQueue<Object> queue) {
      super(referent, queue);
      this.resources = resources;
    }

    void shutdown() {
      clear();
      try {
        if (!resources.isShutdown()) {
          log.debug("Shutting down a BigQuery Storage client evicted from the client cache");
          // An orderly shutdown: calls that are still running complete
          resources.shutdown();
        }
      } catch (RuntimeException e) {
        log.warn("Failed to shut down a BigQuery Storage client", e);
      }
    }
  }
}
