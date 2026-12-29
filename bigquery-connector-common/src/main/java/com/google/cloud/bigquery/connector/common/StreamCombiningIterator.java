/*
 * Copyright 2022 Google LLC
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

import com.google.api.gax.grpc.ChannelPoolSettings;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.ResponseObserver;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.api.gax.rpc.StreamController;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.ReadRowsRequest;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.util.concurrent.UncheckedExecutionException;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An iterator that combines one or more ReadRows requests into a single iterator. Ordering of
 * messages is not guaranteed from the streams.
 *
 * <p>This is adapted from ServerStream in gax. In comparison toServerStream, this implementation
 * also buffers more a configured number of responses instead of a single one. For connections with
 * high latency between client and server this can processing costs. It also allows combining one or
 * more ReadRows calls into single iterator to potentially increase perceived client throughput if
 * that becomes a bottleneck for processing.
 */
public class StreamCombiningIterator implements Iterator<ReadRowsResponse> {
  private static final Logger log = LoggerFactory.getLogger(StreamCombiningIterator.class);
  private static final Object EOS = new Object();
  private static final int NO_CHANNEL = -1;
  // Contains either a ReadRowsResponse, or a terminal object of throwable OR EOS
  // This class is engineered keep responses below capacity unless a terminal state has
  // been reached.
  private final ArrayBlockingQueue<Object> responses;
  private final ArrayBlockingQueue<Observer> observersQueue;
  private final AtomicInteger observersLeft;
  private final int bufferEntriesPerStream;
  private final int numRetries;
  private final Object lock = new Object();
  private final Supplier<ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>>
      readRowsCallable;
  private final Optional<ReadRowsChannelSelector> channelSelector;
  private final Optional<SlowStreamReconnectConfig> slowStreamReconnect;
  private final boolean trustedIdentityTokenEndpoint;
  private final Function<String, Optional<String>> identityTokenSupplier;
  Object last;
  volatile boolean cancelled = false;
  private final Collection<Observer> observers;
  private static final long IDENTITY_TOKEN_TTL_IN_MINUTES = 50;
  private static final long IDENTITY_TOKEN_CACHE_MAX_SIZE = 10_000;
  private static final String STREAMS_SEGMENT = "/streams/";
  private static final Pattern READ_STREAM_ID_PATTERN = Pattern.compile("^[^/\\s]+$");
  // Allowed host suffix for VM identity tokens (covers default, regional, mTLS, and Private Service
  // Connect *.p.googleapis.com endpoints while excluding third-party hosts).
  private static final String TRUSTED_IDENTITY_TOKEN_HOST_SUFFIX = ".googleapis.com";
  private static final int MAX_DNS_HOST_LENGTH = 253;
  private static final int MAX_DNS_LABEL_LENGTH = 63;
  private static final LoadingCache<String, Optional<String>> READ_SESSION_TO_IDENTITY_TOKEN_CACHE =
      CacheBuilder.newBuilder()
          .maximumSize(IDENTITY_TOKEN_CACHE_MAX_SIZE)
          .expireAfterWrite(IDENTITY_TOKEN_TTL_IN_MINUTES, TimeUnit.MINUTES)
          .build(CacheLoader.from(IdentityTokenSupplier::fetchIdentityToken));

  StreamCombiningIterator(
      BigQueryReadClient client,
      Collection<ReadRowsRequest.Builder> requests,
      int bufferEntriesPerStream,
      int numRetries) {
    this(client, requests, bufferEntriesPerStream, numRetries, Optional.empty());
  }

  /**
   * Creates an iterator combining the given ReadRows requests.
   *
   * @param client the read client used to execute each ReadRows call
   * @param requests the ReadRows requests to combine
   * @param bufferEntriesPerStream the maximum number of responses buffered per stream
   * @param numRetries the maximum number of connector-level retries per stream
   * @param channelSelector when present, each ReadRows call is sent on the channel it selects (see
   *     {@link ReadRowsChannelSelector}); otherwise, the client's channel pool assigns calls to
   *     channels round-robin
   */
  StreamCombiningIterator(
      BigQueryReadClient client,
      Collection<ReadRowsRequest.Builder> requests,
      int bufferEntriesPerStream,
      int numRetries,
      Optional<ReadRowsChannelSelector> channelSelector) {
    this(
        client,
        requests,
        bufferEntriesPerStream,
        numRetries,
        channelSelector,
        Optional.empty(),
        StreamCombiningIterator::getCachedIdentityToken);
  }

  /**
   * Creates an iterator combining the given ReadRows requests, with optional slow-stream detection
   * and reconnection.
   *
   * <p>When {@code slowStreamReconnect} is present and the channel pool has more than one channel,
   * streams whose server-side throughput stays far below same-session peers are cancelled and
   * resumed from their last accepted row offset. When {@code channelSelector} is present ({@code
   * LEAST_LOADED}), the reconnect excludes the slow channel and puts it on cooldown; without a
   * selector ({@code ROUND_ROBIN}), the reconnect relies on the channel pool's round-robin rotation
   * (with a ~1/N chance of picking the same channel and no per-channel cooldown).
   */
  StreamCombiningIterator(
      BigQueryReadClient client,
      Collection<ReadRowsRequest.Builder> requests,
      int bufferEntriesPerStream,
      int numRetries,
      Optional<ReadRowsChannelSelector> channelSelector,
      Optional<SlowStreamReconnectConfig> slowStreamReconnect) {
    this(
        client,
        requests,
        bufferEntriesPerStream,
        numRetries,
        channelSelector,
        slowStreamReconnect,
        StreamCombiningIterator::getCachedIdentityToken);
  }

  StreamCombiningIterator(
      BigQueryReadClient client,
      Collection<ReadRowsRequest.Builder> requests,
      int bufferEntriesPerStream,
      int numRetries,
      Optional<ReadRowsChannelSelector> channelSelector,
      Function<String, Optional<String>> identityTokenSupplier) {
    this(
        client,
        requests,
        bufferEntriesPerStream,
        numRetries,
        channelSelector,
        Optional.empty(),
        identityTokenSupplier);
  }

  private StreamCombiningIterator(
      BigQueryReadClient client,
      Collection<ReadRowsRequest.Builder> requests,
      int bufferEntriesPerStream,
      int numRetries,
      Optional<ReadRowsChannelSelector> channelSelector,
      Optional<SlowStreamReconnectConfig> slowStreamReconnect,
      Function<String, Optional<String>> identityTokenSupplier) {
    this(
        InitParams.builder(client::readRowsCallable, requests, bufferEntriesPerStream, numRetries)
            .resolvedEndpoint(resolveClientEndpoint(client))
            .singleChannelPool(isSingleChannelPool(client, channelSelector))
            .channelSelector(channelSelector)
            .slowStreamReconnect(slowStreamReconnect)
            .identityTokenSupplier(identityTokenSupplier)
            .build());
  }

  /** Takes the ReadRows callable directly so unit tests can script callbacks deterministically. */
  @VisibleForTesting
  StreamCombiningIterator(
      Supplier<ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>> readRowsCallable,
      Collection<ReadRowsRequest.Builder> requests,
      int bufferEntriesPerStream,
      int numRetries,
      Optional<ReadRowsChannelSelector> channelSelector,
      Optional<SlowStreamReconnectConfig> slowStreamReconnect) {
    this(
        InitParams.builder(readRowsCallable, requests, bufferEntriesPerStream, numRetries)
            .singleChannelPool(
                channelSelector.map(selector -> selector.getNumChannels() <= 1).orElse(false))
            .channelSelector(channelSelector)
            .slowStreamReconnect(slowStreamReconnect)
            .build());
  }

  private StreamCombiningIterator(InitParams params) {
    this.readRowsCallable = params.readRowsCallable;
    this.channelSelector = params.channelSelector;
    if (params.slowStreamReconnect.isPresent() && params.singleChannelPool) {
      // Reconnecting on a single-channel pool reuses the same TCP connection and cannot move to
      // another network path.
      log.debug(
          "Skipping slow ReadRows stream reconnect because the read client channel pool has only 1"
              + " channel");
      this.slowStreamReconnect = Optional.empty();
    } else {
      this.slowStreamReconnect = params.slowStreamReconnect;
    }
    this.identityTokenSupplier = params.identityTokenSupplier;
    this.trustedIdentityTokenEndpoint = isTrustedIdentityTokenEndpoint(params.resolvedEndpoint);
    if (!this.trustedIdentityTokenEndpoint) {
      log.debug(
          "Omitting identity token for non-Google or unresolved Storage Read endpoint: {}",
          params.resolvedEndpoint);
    }
    observersLeft = new AtomicInteger(params.requests.size());
    this.bufferEntriesPerStream = params.bufferEntriesPerStream;
    Preconditions.checkArgument(
        this.bufferEntriesPerStream > 0,
        "bufferEntriesPerstream must be positive.  Received: %s",
        this.bufferEntriesPerStream);
    if (this.bufferEntriesPerStream > 0 || params.requests.size() > 0) {
      log.info(
          "new combining stream with {} streams and {} buffered entries",
          params.requests.size(),
          this.bufferEntriesPerStream);
    }
    // + 1 to leave space for terminal object.
    responses =
        new ArrayBlockingQueue<>((params.requests.size() * this.bufferEntriesPerStream) + 1);
    observersQueue = new ArrayBlockingQueue<>(params.requests.size() * this.bufferEntriesPerStream);
    this.numRetries = params.numRetries;
    observers = params.requests.stream().map(Observer::new).collect(Collectors.toList());
    boolean initialized = false;
    try {
      for (Observer observer : observers) {
        newConnection(observer, observer.builder, NO_CHANNEL);
      }
      initialized = true;
    } finally {
      if (!initialized) {
        cancel();
      }
    }
  }

  private static final class InitParams {
    final Supplier<ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>> readRowsCallable;
    final String resolvedEndpoint;
    final boolean singleChannelPool;
    final Collection<ReadRowsRequest.Builder> requests;
    final int bufferEntriesPerStream;
    final int numRetries;
    final Optional<ReadRowsChannelSelector> channelSelector;
    final Optional<SlowStreamReconnectConfig> slowStreamReconnect;
    final Function<String, Optional<String>> identityTokenSupplier;

    private InitParams(Builder builder) {
      this.readRowsCallable = builder.readRowsCallable;
      this.resolvedEndpoint = builder.resolvedEndpoint;
      this.singleChannelPool = builder.singleChannelPool;
      this.requests = builder.requests;
      this.bufferEntriesPerStream = builder.bufferEntriesPerStream;
      this.numRetries = builder.numRetries;
      this.channelSelector = builder.channelSelector;
      this.slowStreamReconnect = builder.slowStreamReconnect;
      this.identityTokenSupplier = builder.identityTokenSupplier;
    }

    static Builder builder(
        Supplier<ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>> readRowsCallable,
        Collection<ReadRowsRequest.Builder> requests,
        int bufferEntriesPerStream,
        int numRetries) {
      return new Builder(readRowsCallable, requests, bufferEntriesPerStream, numRetries);
    }

    private static final class Builder {
      private final Supplier<ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>>
          readRowsCallable;
      private final Collection<ReadRowsRequest.Builder> requests;
      private final int bufferEntriesPerStream;
      private final int numRetries;
      private String resolvedEndpoint;
      private boolean singleChannelPool;
      private Optional<ReadRowsChannelSelector> channelSelector = Optional.empty();
      private Optional<SlowStreamReconnectConfig> slowStreamReconnect = Optional.empty();
      private Function<String, Optional<String>> identityTokenSupplier =
          StreamCombiningIterator::getCachedIdentityToken;

      private Builder(
          Supplier<ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>> readRowsCallable,
          Collection<ReadRowsRequest.Builder> requests,
          int bufferEntriesPerStream,
          int numRetries) {
        this.readRowsCallable = readRowsCallable;
        this.requests = requests;
        this.bufferEntriesPerStream = bufferEntriesPerStream;
        this.numRetries = numRetries;
      }

      Builder resolvedEndpoint(String resolvedEndpoint) {
        this.resolvedEndpoint = resolvedEndpoint;
        return this;
      }

      Builder singleChannelPool(boolean singleChannelPool) {
        this.singleChannelPool = singleChannelPool;
        return this;
      }

      Builder channelSelector(Optional<ReadRowsChannelSelector> channelSelector) {
        this.channelSelector = channelSelector;
        return this;
      }

      Builder slowStreamReconnect(Optional<SlowStreamReconnectConfig> slowStreamReconnect) {
        this.slowStreamReconnect = slowStreamReconnect;
        return this;
      }

      Builder identityTokenSupplier(Function<String, Optional<String>> identityTokenSupplier) {
        this.identityTokenSupplier = identityTokenSupplier;
        return this;
      }

      InitParams build() {
        return new InitParams(this);
      }
    }
  }

  void stopWithError(Throwable error) {
    synchronized (lock) {
      if (cancelled) {
        return;
      }

      try {
        completeStream(/*addEos=*/ false);
      } finally {
        Preconditions.checkState(
            responses.add(error), "Responses should always have capacity to add element");
      }
    }
  }

  private boolean hasActiveObservers() {
    return observersLeft.get() > 0;
  }

  /**
   * Consumes the next response and asynchronously request the next response from the observer.
   *
   * @return The next response.
   * @throws NoSuchElementException If the stream has been consumed or cancelled.
   */
  @Override
  public ReadRowsResponse next() {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    try {
      Observer observer = observersQueue.poll();
      Preconditions.checkState(observer != null);
      observer.request();
      @SuppressWarnings("unchecked")
      ReadRowsResponse tmp = (ReadRowsResponse) last;
      return tmp;
    } finally {
      if (last != EOS) {
        last = null;
      }
    }
  }

  /**
   * Checks if the stream has been fully consumed or cancelled. This method will block until the
   * observer enqueues another event (response or completion event). If the observer encountered an
   * error, this method will propagate the error and put itself into an error where it will always
   * return the same error.
   *
   * @return true If iterator has more responses.
   */
  @Override
  public boolean hasNext() {
    if (last == null) {
      try {
        last = responses.take();
      } catch (InterruptedException e) {
        cancel();
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }
    // Preserve async error while keeping the caller's stacktrace as a suppressed exception
    if (last instanceof RuntimeException) {
      RuntimeException runtimeException = (RuntimeException) last;
      runtimeException.addSuppressed(new RuntimeException("Asynchronous task failed"));
      throw runtimeException;
    }

    // This should never really happen because currently gax doesn't throw checked exceptions.
    // Wrap checked exceptions. This will preserve both the caller's stacktrace and the async error.
    if (last instanceof Throwable) {
      Throwable throwable = (Throwable) last;
      throw new UncheckedExecutionException(throwable);
    }

    return last != EOS;
  }

  public void cancel() {
    synchronized (lock) {
      if (cancelled) {
        return;
      }
      completeStream(/*addEos=*/ true);
    }
  }

  private void maybeFinished() {
    synchronized (lock) {
      if (cancelled) {
        return;
      }
      if (hasActiveObservers()) {
        return;
      }
      completeStream(/*addEos=*/ true);
    }
    for (Observer observer : observers) {
      observer.cancel();
    }
  }

  private void completeStream(boolean addEos) {
    cancelled = true;
    observersLeft.set(0);
    try {
      for (Observer observer : observers) {
        observer.cancel();
      }
    } finally {
      if (addEos) {
        responses.add(EOS);
      }
    }
  }

  static Optional<String> parseReadSessionId(String stream) {
    if (stream == null) {
      return Optional.empty();
    }
    int streamsIndex = stream.indexOf(STREAMS_SEGMENT);
    if (streamsIndex > 0) {
      String sessionId = stream.substring(0, streamsIndex);
      String streamId = stream.substring(streamsIndex + STREAMS_SEGMENT.length());
      if (IdentityTokenSupplier.isValidReadSessionId(sessionId)
          && READ_STREAM_ID_PATTERN.matcher(streamId).matches()) {
        return Optional.of(sessionId);
      }
    }
    log.warn("Stream name is not in canonical Read API format; omitting identity token");
    return Optional.empty();
  }

  static String resolveClientEndpoint(BigQueryReadClient client) {
    if (client == null || client.getSettings() == null) {
      return null;
    }
    return client.getSettings().getEndpoint();
  }

  static boolean isTrustedIdentityTokenEndpoint(String endpoint) {
    if (endpoint == null) {
      return false;
    }
    String normalized = endpoint.toLowerCase(Locale.ROOT);
    int colonIndex = normalized.lastIndexOf(':');
    if (colonIndex <= 0 || colonIndex == normalized.length() - 1) {
      return false;
    }
    String host = normalized.substring(0, colonIndex);
    String portPart = normalized.substring(colonIndex + 1);
    if (!isValidPort(portPart)
        || host.length() > MAX_DNS_HOST_LENGTH
        || !host.endsWith(TRUSTED_IDENTITY_TOKEN_HOST_SUFFIX)) {
      return false;
    }
    String prefix = host.substring(0, host.length() - TRUSTED_IDENTITY_TOKEN_HOST_SUFFIX.length());
    return !prefix.isEmpty() && isValidDnsLabels(prefix);
  }

  private static boolean isValidPort(String portPart) {
    if (portPart.isEmpty() || portPart.length() > 5) {
      return false;
    }
    for (int i = 0; i < portPart.length(); i++) {
      char c = portPart.charAt(i);
      if (c < '0' || c > '9') {
        return false;
      }
    }
    int port = Integer.parseInt(portPart);
    return port >= 1 && port <= 65535;
  }

  // Validates dot-separated RFC 1035/1123 DNS labels (1-63 lowercase ASCII letters, digits, or
  // interior hyphens per label; e.g. valid: "us-bigquerystorage", "bigquerystorage-psc.p";
  // invalid: "-bad", "bad-", "a..b", "user@host"). Implemented as a linear scan rather than a
  // repeated-group regex to avoid recursive regex stack-overflow risk on large inputs.
  private static boolean isValidDnsLabels(String labels) {
    int labelLen = 0;
    char lastChar = '\0';
    for (int i = 0; i < labels.length(); i++) {
      char c = labels.charAt(i);
      if (c == '.') {
        if (labelLen == 0 || lastChar == '-') {
          return false;
        }
        labelLen = 0;
      } else if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
        labelLen++;
        if (labelLen > MAX_DNS_LABEL_LENGTH) {
          return false;
        }
      } else if (c == '-') {
        if (labelLen == 0) {
          return false;
        }
        labelLen++;
        if (labelLen > MAX_DNS_LABEL_LENGTH) {
          return false;
        }
      } else {
        return false;
      }
      lastChar = c;
    }
    return labelLen > 0 && lastChar != '-';
  }

  private static Optional<String> getCachedIdentityToken(String readSessionId) {
    try {
      return READ_SESSION_TO_IDENTITY_TOKEN_CACHE.get(readSessionId);
    } catch (ExecutionException e) {
      log.error("Unable to obtain identity token", e);
      return Optional.empty();
    }
  }

  static Optional<String> extractSessionName(String stream) {
    if (stream == null) {
      return Optional.empty();
    }
    int streamsIndex = stream.indexOf(STREAMS_SEGMENT);
    if (streamsIndex <= 0) {
      return Optional.empty();
    }
    return Optional.of(stream.substring(0, streamsIndex));
  }

  static boolean isSingleChannelPool(
      BigQueryReadClient client, Optional<ReadRowsChannelSelector> channelSelector) {
    if (channelSelector.isPresent()) {
      return channelSelector.get().getNumChannels() <= 1;
    }
    if (client != null && client.getSettings() != null) {
      TransportChannelProvider provider = client.getSettings().getTransportChannelProvider();
      if (provider instanceof InstantiatingGrpcChannelProvider) {
        ChannelPoolSettings poolSettings =
            ((InstantiatingGrpcChannelProvider) provider).getChannelPoolSettings();
        if (poolSettings != null) {
          return poolSettings.getMaxChannelCount() <= 1;
        }
      }
    }
    return false;
  }

  private static String formatChannel(int channel) {
    return channel == NO_CHANNEL ? "round-robin" : String.valueOf(channel);
  }

  private static String formatMegabytesPerSecond(double bytesPerSecond) {
    return String.format(Locale.ROOT, "%.1f", bytesPerSecond / 1_000_000.0);
  }

  /**
   * Starts a ReadRows call for the observer's stream and returns the acquired channel index, or
   * {@link #NO_CHANNEL} when no channel selector is used or the iterator was cancelled. With a
   * channel selector, the call is never sent on {@code excludedChannel} ({@link #NO_CHANNEL}
   * excludes none) unless the pool has only one channel.
   */
  private int newConnection(
      Observer observer, ReadRowsRequest.Builder request, int excludedChannel) {
    synchronized (lock) {
      // A retried or reconnected stream is assigned a channel again, as the previous one may no
      // longer be the least loaded or may be slow.
      observer.releaseChannel();
      if (!cancelled) {
        GrpcCallContext callContext = GrpcCallContext.createDefault();
        if (trustedIdentityTokenEndpoint) {
          callContext =
              parseReadSessionId(request.getReadStream())
                  .flatMap(identityTokenSupplier)
                  .map(
                      token ->
                          GrpcCallContext.createDefault()
                              .withExtraHeaders(
                                  Collections.singletonMap(
                                      "x-bigquerystorage-api-token",
                                      Collections.singletonList(token))))
                  .orElse(callContext);
        }
        boolean started = false;
        try {
          int assignedChannel = NO_CHANNEL;
          if (channelSelector.isPresent()) {
            ReadRowsChannelSelector selector = channelSelector.get();
            assignedChannel =
                excludedChannel == NO_CHANNEL
                    ? selector.acquire()
                    : selector.acquireExcluding(excludedChannel);
            observer.channel.set(assignedChannel);
            callContext = callContext.withChannelAffinity(assignedChannel);
            log.debug(
                "ReadRows call for stream {} sent on channel {}",
                request.getReadStream(),
                assignedChannel);
          }
          readRowsCallable
              .get()
              .call(request.build(), observer.newAttempt(assignedChannel), callContext);
          started = true;
          return assignedChannel;
        } finally {
          if (!started) {
            synchronized (observer.controllerLock) {
              observer.currentAttempt = null;
            }
            // No-op when no channel was acquired.
            observer.releaseChannel();
          }
        }
      }
    }
    return NO_CHANNEL;
  }

  /**
   * State of one stream across the ReadRows calls ("attempts") made for it. Each call gets its own
   * {@link Attempt} observer, so late callbacks from a replaced call (after a retry or slow-stream
   * reconnect) are ignored instead of modifying this stream's state.
   */
  class Observer {
    /* Offset into the stream that this is processing. */
    private long readRowsCount = 0;
    /* Number of retries so far on this observer */
    private int retries = 0;
    /**
     * All methods accessing controller must be synchronized using controllerLock. The states of
     * this object are: - Fresh object: null - Stream ready (receiving responses): not null -
     * Retrying stream: null - Stream Finished: null
     */
    StreamController controller;
    // Number of responses enqueued in the main iterator, plus the responses requested from the
    // current controller that haven't been received yet.
    AtomicInteger enqueuedCount = new AtomicInteger(0);
    // Number of responses requested from the current controller that haven't been received yet.
    private final AtomicInteger outstandingRequests = new AtomicInteger(0);
    private final Object controllerLock = new Object();

    // The ReadRows request.  Uses a builder so offset can easily be set for retry.
    ReadRowsRequest.Builder builder;
    private final Optional<String> sessionId;
    // Key used in ReadRowsThroughputStats so stats entries do not retain Observer or the iterator.
    private final Object statsKey = new Object();

    // The channel acquired from channelSelector for the current call, or NO_CHANNEL.
    final AtomicInteger channel = new AtomicInteger(NO_CHANNEL);

    // Observer of the active call. Replaced only under lock/controllerLock or from a callback of
    // the active call, so callbacks of cancelled or replaced calls are dropped.
    private volatile Attempt currentAttempt;

    // Cross-attempt slow-stream tracking state, guarded by controllerLock.
    private int reconnects = 0;
    private long demandStartNanos;

    Observer(ReadRowsRequest.Builder builder) {
      this.builder = builder;
      this.sessionId = extractSessionName(builder.getReadStream());
    }

    /** Creates the observer for a new call, marking any previous call's observer stale. */
    Attempt newAttempt(int attemptChannel) {
      Attempt attempt = new Attempt(attemptChannel);
      synchronized (controllerLock) {
        currentAttempt = attempt;
      }
      return attempt;
    }

    /** Releases the channel acquired for the current call, if any. Safe to call repeatedly. */
    void releaseChannel() {
      int acquired = channel.getAndSet(NO_CHANNEL);
      if (acquired != NO_CHANNEL) {
        channelSelector.ifPresent(selector -> selector.release(acquired));
      }
    }

    private void removeActiveStats() {
      if (slowStreamReconnect.isPresent() && sessionId.isPresent()) {
        slowStreamReconnect.get().stats.remove(sessionId.get(), statsKey);
      }
    }

    public synchronized void request() {

      if (cancelled) {
        return;
      }
      boolean canExit = false;
      int count = enqueuedCount.decrementAndGet();

      // Division by is somewhat arbitrary, a better solution would instument
      // timing and start refreshing just in time.
      if (count > (bufferEntriesPerStream / 4)) {
        // Default netty/gRPC values can oversubscribe streams which can
        // cause thread contention.  By waiting for the buffer to run down
        // it causes natural thead back-pressure to allow application work
        // to succeed.
        return;
      }
      int addBack = bufferEntriesPerStream - count;
      Preconditions.checkState(addBack > 0);

      while (!canExit) {

        synchronized (controllerLock) {
          if (controller == null) {
            return;
          }

          // When not null there are a few cases to consider:
          // 1.  Stream is active, so we want to request here.
          // 2.  Stream is active but onError has been called and blocked on the lock.
          //     In this case by decrementing above the new request should be taken care
          //     after clearing and creating the new stream.
          // 3.  The stream has no more messages.
          // 4.  Stream is inactive (still initializing).
          try {
            controller.request(addBack);
            // Counted only once requested, so that no demand is counted while there is no
            // controller, e.g. between a retryable error and the start of the retried stream.
            enqueuedCount.addAndGet(addBack);
            if (outstandingRequests.getAndAdd(addBack) == 0 && slowStreamReconnect.isPresent()) {
              // Nothing was requested until now, so the wait for the next response starts here.
              demandStartNanos = slowStreamReconnect.get().ticker.read();
            }
            canExit = true;
          } catch (RuntimeException e) {
            // controller might not be started and javadoc isn't clear if it is on its path
            // to shutdown on what should happen.
            log.info("Exception on flow control request {} {}", e, builder.getReadStream());
          }
        }
      }
    }

    public void cancel() {
      synchronized (controllerLock) {
        currentAttempt = null;
        if (controller != null) {
          try {
            controller.cancel();
          } catch (RuntimeException e) {
            // There could be edge cases here where controller is already cancelled or not yet
            // read or something else is happening.  We don't want this to be fatal.
          }
          controller = null;
        }
        removeActiveStats();
      }
      releaseChannel();
    }

    /** Observer of one ReadRows call of this stream. Drops its callbacks once it is stale. */
    final class Attempt implements ResponseObserver<ReadRowsResponse> {
      final int attemptChannel;

      // Per-attempt slow-stream window state, guarded by controllerLock. A window starts at the
      // first response of the call so server startup latency is excluded. windowWaitNanos counts
      // only the time when responses were requested but not yet received, excluding consumer time.
      private boolean windowStarted = false;
      private long windowStartNanos;
      private long windowWaitNanos;
      private long windowBytes;
      private int windowResponses;
      private boolean windowThrottled;

      Attempt(int attemptChannel) {
        this.attemptChannel = attemptChannel;
      }

      @Override
      public void onStart(StreamController controller) {
        synchronized (StreamCombiningIterator.this.lock) {
          if (cancelled || currentAttempt != this) {
            controller.cancel();
            return;
          }
          synchronized (controllerLock) {
            Observer.this.controller = controller;
            controller.disableAutoInboundFlowControl();
            // When this is a retried stream, the responses requested from the previous stream that
            // were never received won't arrive, so stop counting them. Otherwise the count could
            // stay above the refill threshold and nothing would be requested from the new stream.
            enqueuedCount.addAndGet(-outstandingRequests.getAndSet(0));
            windowStarted = false;
            // Register one more because request always decrements.
            enqueuedCount.incrementAndGet();
          }
          // Call request() outside controllerLock so lock order stays lock -> Observer.this ->
          // controllerLock, matching the consumer thread's next() -> observer.request().
          Observer.this.request();
        }
      }

      @Override
      public void onResponse(ReadRowsResponse value) {
        long now = 0;
        synchronized (controllerLock) {
          if (currentAttempt != this) {
            return;
          }
          outstandingRequests.decrementAndGet();
          if (slowStreamReconnect.isPresent()) {
            now = slowStreamReconnect.get().ticker.read();
            recordResponse(now, value);
          }
        }
        readRowsCount += value.getRowCount();
        // Note we don't take a global lock here, so ordering of observers might be different then
        // responses.  This should be OK because it should balance out in the end (there should
        // never be more then bufferResponses enquered from any given observer at any time).
        // Ordering is important to ensure there is always an observer present for the given
        // response.
        Preconditions.checkState(observersQueue.add(Observer.this));
        Preconditions.checkState(responses.add(value), "Expected capacity in responses");
        if (slowStreamReconnect.isPresent()) {
          maybeReconnect(slowStreamReconnect.get(), now);
        }
      }

      @Override
      public void onError(Throwable t) {
        synchronized (StreamCombiningIterator.this.lock) {
          if (cancelled || currentAttempt != this) {
            return;
          }
          // if relevant, retry the read, from the last read position
          if (BigQueryUtil.isRetryable(t) && retries < numRetries) {
            synchronized (controllerLock) {
              currentAttempt = null;
              controller = null;
              removeActiveStats();
            }
            builder.setOffset(readRowsCount);
            retries++;
            boolean started = false;
            try {
              newConnection(Observer.this, builder, NO_CHANNEL);
              started = true;
            } catch (Exception syncError) {
              stopWithError(syncError);
              started = true;
            } finally {
              if (!started) {
                StreamCombiningIterator.this.cancel();
              }
            }
          } else {
            synchronized (controllerLock) {
              currentAttempt = null;
              controller = null;
              removeActiveStats();
            }
            releaseChannel();
            if (BigQueryUtil.isReadSessionExpired(t)) {
              RuntimeException runtimeException =
                  new RuntimeException(
                      "Read session expired after 6 hours. Dataframes on BigQuery tables cannot be "
                          + "operated on beyond this time-limit. Your options: "
                          + "(1) try finishing within 6 hours, "
                          + "(2) use Spark dataframe caching, "
                          + "(3) read from a newly created BigQuery dataframe.",
                      t);
              stopWithError(runtimeException);
            } else {
              stopWithError(t);
            }
          }
        }
      }

      @Override
      public void onComplete() {
        synchronized (StreamCombiningIterator.this.lock) {
          if (cancelled || currentAttempt != this) {
            return;
          }
          synchronized (controllerLock) {
            currentAttempt = null;
            controller = null;
            recordCompletedStats();
          }
          releaseChannel();
          observersLeft.decrementAndGet();
          maybeFinished();
        }
      }

      // Called with controllerLock held.
      private void recordResponse(long now, ReadRowsResponse value) {
        if (!windowStarted) {
          // The time to the first response includes the server starting the stream, so the first
          // window starts here.
          windowStarted = true;
          startWindow(now);
        } else {
          long waitDelta = now - demandStartNanos;
          if (waitDelta > 0) {
            windowWaitNanos += waitDelta;
          }
          windowBytes += value.getSerializedSize();
          windowResponses++;
          if (value.hasThrottleState() && value.getThrottleState().getThrottlePercent() > 0) {
            windowThrottled = true;
          }
        }
        // If more responses are still requested, the wait for the next one starts now.
        demandStartNanos = now;
      }

      // Called with controllerLock held.
      private void startWindow(long now) {
        windowStartNanos = now;
        windowWaitNanos = 0;
        windowBytes = 0;
        windowResponses = 0;
        windowThrottled = false;
      }

      /**
       * Evaluates the window when it completes and reconnects the stream on another channel if the
       * window was slow relative to same-session peers. Called from a callback of this attempt
       * after the response has been enqueued.
       */
      private void maybeReconnect(SlowStreamReconnectConfig config, long now) {
        long elapsed;
        long waitNanos;
        long bytes;
        int responsesInWindow;
        boolean throttled;
        double waitFraction = 0.0;
        double bytesPerSecond = 0.0;
        synchronized (controllerLock) {
          if (currentAttempt != this || !windowStarted) {
            return;
          }
          elapsed = now - windowStartNanos;
          // Wait for both a full window and at least minWindowResponses before closing the window,
          // so very slow streams with large responses are evaluated instead of discarded and reset.
          // Completely stalled streams (0 responses) never re-enter onResponse and would need a
          // separate timer.
          if (elapsed < config.windowNanos || windowResponses < config.minWindowResponses) {
            return;
          }
          waitNanos = windowWaitNanos;
          bytes = windowBytes;
          responsesInWindow = windowResponses;
          throttled = windowThrottled;
          startWindow(now);
          if (!throttled && waitNanos > 0) {
            waitFraction = (double) waitNanos / elapsed;
            // Only publish server-bound windows; consumer-bound windows can deliver buffered frames
            // with tiny wait times and inflate the session reference.
            if (waitFraction >= config.minWaitFraction) {
              bytesPerSecond = bytes * 1e9 / waitNanos;
              double measuredRate = bytesPerSecond;
              sessionId.ifPresent(id -> config.stats.recordActive(id, statsKey, measuredRate));
            }
          }
        }
        if (throttled) {
          log.debug(
              "Skipping slow-stream evaluation for ReadRows stream {} because server reported"
                  + " throttling during the window",
              builder.getReadStream());
          return;
        }
        if (waitNanos <= 0 || waitFraction < config.minWaitFraction) {
          log.debug(
              "Skipping slow-stream evaluation for ReadRows stream {}: consumer-bound window"
                  + " (responses={}, wait={}%)",
              builder.getReadStream(), responsesInWindow, Math.round(waitFraction * 100));
          return;
        }
        double reference =
            sessionId.map(id -> config.stats.medianExcluding(id, statsKey)).orElse(Double.NaN);
        boolean slow =
            bytesPerSecond < config.slowBytesPerSecond
                && !Double.isNaN(reference)
                && bytesPerSecond * config.relativeFactor < reference;
        if (log.isDebugEnabled()) {
          log.debug(
              "ReadRows stream {} window: responses={}, wait={}%, throughput={} MB/s, session"
                  + " reference={} MB/s, slow={}",
              builder.getReadStream(),
              responsesInWindow,
              Math.round(waitFraction * 100),
              formatMegabytesPerSecond(bytesPerSecond),
              Double.isNaN(reference) ? "n/a" : formatMegabytesPerSecond(reference),
              slow);
        }
        if (!slow || reconnects >= config.maxReconnectsPerStream) {
          return;
        }
        reconnect(config, bytesPerSecond, waitFraction, reference);
      }

      /**
       * Cancels the slow call, places its channel on cooldown (when using a selector), and resumes
       * the stream from the last accepted row offset on another channel.
       */
      private void reconnect(
          SlowStreamReconnectConfig config,
          double bytesPerSecond,
          double waitFraction,
          double reference) {
        synchronized (StreamCombiningIterator.this.lock) {
          if (cancelled || currentAttempt != this) {
            return;
          }
          StreamController oldController;
          synchronized (controllerLock) {
            // From here on, late callbacks of the replaced call are dropped.
            currentAttempt = null;
            oldController = controller;
            controller = null;
            // Responses requested from the old call that have not arrived will be dropped, so stop
            // counting them, matching the error-retry path.
            enqueuedCount.addAndGet(-outstandingRequests.getAndSet(0));
            removeActiveStats();
          }
          reconnects++;
          int slowChannel = attemptChannel;
          if (slowChannel != NO_CHANNEL) {
            channelSelector.ifPresent(
                selector -> selector.putOnCooldown(slowChannel, config.channelCooldownNanos));
          }
          if (oldController != null) {
            try {
              oldController.cancel();
            } catch (RuntimeException e) {
              log.debug("Error cancelling slow ReadRows call", e);
            }
          }
          builder.setOffset(readRowsCount);
          boolean started = false;
          try {
            int newChannel = newConnection(Observer.this, builder, slowChannel);
            started = true;
            log.info(
                "Reconnecting slow ReadRows stream {} (reconnect {}/{}): channel {} -> {}, offset"
                    + " {}, throughput {} MB/s ({}% waiting) vs session reference {} MB/s",
                builder.getReadStream(),
                reconnects,
                config.maxReconnectsPerStream,
                formatChannel(slowChannel),
                formatChannel(newChannel),
                readRowsCount,
                formatMegabytesPerSecond(bytesPerSecond),
                Math.round(waitFraction * 100),
                formatMegabytesPerSecond(reference));
          } catch (Exception e) {
            log.warn(
                "Failed to reconnect slow ReadRows stream {} from channel {} at offset {}",
                builder.getReadStream(),
                formatChannel(slowChannel),
                readRowsCount,
                e);
            stopWithError(e);
            started = true;
          } finally {
            if (!started) {
              StreamCombiningIterator.this.cancel();
            }
          }
        }
      }

      // Called with controllerLock held.
      private void recordCompletedStats() {
        if (!slowStreamReconnect.isPresent() || !sessionId.isPresent()) {
          return;
        }
        SlowStreamReconnectConfig config = slowStreamReconnect.get();
        OptionalDouble finalWindowRate = OptionalDouble.empty();
        if (windowStarted
            && !windowThrottled
            && windowResponses >= config.minCompletedStreamResponses
            && windowWaitNanos >= config.minCompletedStreamWaitNanos) {
          long elapsed = config.ticker.read() - windowStartNanos;
          if (elapsed > 0 && (double) windowWaitNanos / elapsed >= config.minWaitFraction) {
            double bytesPerSecond = windowBytes * 1e9 / windowWaitNanos;
            if (Double.isFinite(bytesPerSecond) && bytesPerSecond > 0) {
              finalWindowRate = OptionalDouble.of(bytesPerSecond);
            }
          }
        }
        config.stats.markFinished(sessionId.get(), statsKey, finalWindowRate);
      }
    }
  }
}
