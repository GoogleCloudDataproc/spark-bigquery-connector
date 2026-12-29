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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.ChannelPoolSettings;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.ResponseObserver;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.api.gax.rpc.StreamController;
import com.google.cloud.bigquery.storage.v1.ArrowRecordBatch;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BigQueryReadGrpc.BigQueryReadImplBase;
import com.google.cloud.bigquery.storage.v1.BigQueryReadSettings;
import com.google.cloud.bigquery.storage.v1.ReadRowsRequest;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.StreamStats;
import com.google.cloud.bigquery.storage.v1.ThrottleState;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests slow-stream detection, reconnection, channel cooldown, and stale-callback isolation in
 * {@link StreamCombiningIterator} using both an in-process gRPC channel pool and scripted calls
 * with a deterministic clock.
 */
public class StreamCombiningIteratorSlowStreamReconnectTest {

  private static final int POOL_SIZE = 3;
  private static final String SESSION_A = "projects/p/locations/us/sessions/s";
  private static final String SESSION_B = "projects/p/locations/us/sessions/other";
  private static final String STREAM_PREFIX_A = SESSION_A + "/streams/";
  private static final Metadata.Key<String> CHANNEL_HEADER =
      Metadata.Key.of("x-test-channel", Metadata.ASCII_STRING_MARSHALLER);
  private static final Context.Key<String> CHANNEL_CONTEXT_KEY = Context.key("test-channel");
  private static final long ROWS_PER_RESPONSE = 10;
  private static final ByteString PAYLOAD = ByteString.copyFrom(new byte[4096]);
  // 128 KB payloads for in-process gRPC pool tests give wide throughput separation between slow
  // channels (~2.2 MB/s at 60 ms/response) and fast channels (~65 MB/s at 2 ms/response), while
  // keeping fast channels server-bound (high waitFraction) so they publish to session stats.
  private static final ByteString IN_PROCESS_PAYLOAD = ByteString.copyFrom(new byte[131_072]);
  private static final long SLOW_DELAY_MILLIS = 60;
  private static final long FAST_DELAY_MILLIS = 2;
  private static final double FAST_PEER_BYTES_PER_SECOND = 100_000_000.0;

  private final FakeReadService service = new FakeReadService();
  private String serverName;
  private Server server;
  private BigQueryReadClient client;
  private final List<BigQueryReadClient> extraClients = new ArrayList<>();
  private final List<StreamCombiningIterator> iterators = new ArrayList<>();

  @Before
  public void setUp() throws Exception {
    serverName = InProcessServerBuilder.generateName();
    ServerInterceptor channelHeaderToContext =
        new ServerInterceptor() {
          @Override
          public <Q, R> ServerCall.Listener<Q> interceptCall(
              ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
            Context context =
                Context.current().withValue(CHANNEL_CONTEXT_KEY, headers.get(CHANNEL_HEADER));
            return Contexts.interceptCall(context, call, headers, next);
          }
        };
    server =
        InProcessServerBuilder.forName(serverName)
            .addService(ServerInterceptors.intercept(service, channelHeaderToContext))
            .build()
            .start();
    client = createPooledClient(POOL_SIZE);
  }

  private BigQueryReadClient createPooledClient(int poolSize) throws Exception {
    AtomicInteger nextChannelIndex = new AtomicInteger();
    InstantiatingGrpcChannelProvider channelProvider =
        BigQueryReadSettings.defaultGrpcTransportProviderBuilder()
            .setChannelPoolSettings(ChannelPoolSettings.staticallySized(poolSize))
            .setChannelConfigurator(
                ignored -> {
                  Metadata headers = new Metadata();
                  headers.put(CHANNEL_HEADER, String.valueOf(nextChannelIndex.getAndIncrement()));
                  return InProcessChannelBuilder.forName(serverName)
                      .intercept(MetadataUtils.newAttachHeadersInterceptor(headers));
                })
            .build();
    BigQueryReadSettings.Builder settingsBuilder =
        BigQueryReadSettings.newBuilder()
            .setCredentialsProvider(NoCredentialsProvider.create())
            .setTransportChannelProvider(channelProvider);
    settingsBuilder
        .readRowsSettings()
        .setRetrySettings(
            settingsBuilder
                .readRowsSettings()
                .getRetrySettings()
                .toBuilder()
                .setMaxAttempts(1)
                .build());
    return BigQueryReadClient.create(settingsBuilder.build());
  }

  @After
  public void tearDown() throws Exception {
    try {
      // Cancel iterators on a bounded daemon thread so a deadlocked test still tears down cleanly.
      Thread canceller =
          newDaemonThread(
              () -> {
                for (StreamCombiningIterator iterator : iterators) {
                  iterator.cancel();
                }
              });
      canceller.start();
      canceller.join(2_000);
    } finally {
      service.stop();
      client.close();
      client.awaitTermination(5, TimeUnit.SECONDS);
      for (BigQueryReadClient extra : extraClients) {
        extra.close();
        extra.awaitTermination(5, TimeUnit.SECONDS);
      }
      server.shutdownNow();
      server.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test(timeout = 60_000)
  public void withoutReconnectASlowStreamStaysOnItsChannel() {
    service.slowStreams.add(STREAM_PREFIX_A + "slow");
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE);
    StreamCombiningIterator iterator =
        newIterator(
            ImmutableList.of(STREAM_PREFIX_A + "slow"),
            20,
            1,
            Optional.of(selector),
            Optional.empty());

    assertThat(readAllStartRows(iterator)).isEqualTo(expectedStartRows(20));

    assertThat(service.attemptsOf(STREAM_PREFIX_A + "slow")).hasSize(1);
  }

  @Test(timeout = 60_000)
  public void leastLoadedMovesASlowStreamToAnotherChannelAndPutsSlowChannelOnCooldown() {
    readSlowStreamWithSelector(/* bufferEntriesPerStream= */ 1);
  }

  @Test(timeout = 60_000)
  public void leastLoadedMovesASlowStreamWithResponsesStillRequestedFromTheSlowCall() {
    // With more than one buffered response, responses are still requested from the slow call when
    // it is replaced, and those that arrive later must be dropped.
    readSlowStreamWithSelector(/* bufferEntriesPerStream= */ 4);
  }

  private void readSlowStreamWithSelector(int bufferEntriesPerStream) {
    String stream = STREAM_PREFIX_A + "slow";
    service.slowStreams.add(stream);
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    stats.recordActive(SESSION_A, new Object(), FAST_PEER_BYTES_PER_SECOND);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE);
    StreamCombiningIterator iterator =
        newIterator(
            ImmutableList.of(stream),
            100,
            bufferEntriesPerStream,
            Optional.of(selector),
            Optional.of(scaledConfig(stats)));

    assertThat(readAllStartRows(iterator)).isEqualTo(expectedStartRows(100));

    List<Attempt> attempts = service.attemptsOf(stream);
    assertThat(attempts).hasSize(2);
    assertThat(attempts.get(0).offset).isEqualTo(0L);
    assertThat(attempts.get(1).offset).isGreaterThan(0L);
    assertThat(attempts.get(1).channel).isNotEqualTo(attempts.get(0).channel);
    assertThat(selector.getActiveStreams()).asList().containsExactly(0, 0, 0);
    // The slow channel is cooling down so subsequent streams avoid it.
    assertThat(selector.isCoolingDown(attempts.get(0).channel)).isTrue();
  }

  @Test(timeout = 60_000)
  public void roundRobinMovesASlowStreamToAnotherChannel() {
    String stream = STREAM_PREFIX_A + "slow";
    service.slowStreams.add(stream);
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    stats.recordActive(SESSION_A, new Object(), FAST_PEER_BYTES_PER_SECOND);
    StreamCombiningIterator iterator =
        newIterator(
            ImmutableList.of(stream), 100, 1, Optional.empty(), Optional.of(scaledConfig(stats)));

    assertThat(readAllStartRows(iterator)).isEqualTo(expectedStartRows(100));

    List<Attempt> attempts = service.attemptsOf(stream);
    assertThat(attempts).hasSize(2);
    assertThat(attempts.get(1).offset).isGreaterThan(0L);
    // Round-robin advances to the next channel of the pool.
    assertThat(attempts.get(1).channel).isNotEqualTo(attempts.get(0).channel);
  }

  @Test(timeout = 30_000)
  public void doesNotReconnectAFastStream() {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    // Even if another peer appears much faster, the stream's own rate (~25 MB/s) exceeds the 20
    // MB/s absolute floor.
    stats.recordActive(SESSION_A, new Object(), 500_000_000.0);
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "fast")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall first = calls.get(0);
    first.observer.onStart(first.controller);

    ByteString payload1Mb = ByteString.copyFrom(new byte[1_000_000]);
    first.observer.onResponse(FakeReadService.response(0, payload1Mb));
    for (int i = 1; i <= 260; i++) {
      assertThat(iterator.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      ticker.advanceMillis(40);
      first.observer.onResponse(FakeReadService.response(i * ROWS_PER_RESPONSE, payload1Mb));
    }
    first.observer.onComplete();
    assertThat(iterator.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    assertThat(iterator.hasNext()).isFalse();

    assertThat(calls).hasSize(1);
    assertThat(first.controller.cancelled).isFalse();
  }

  @Test(timeout = 30_000)
  public void doesNotReconnectAStreamWithASlowConsumer() {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_A, new Object(), 500_000_000.0);
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "slow")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall first = calls.get(0);
    first.observer.onStart(first.controller);

    // Consumer pauses 5 s between responses while server responds in 10 ms (waitFraction << 0.8).
    first.observer.onResponse(FakeReadService.response(0));
    for (int i = 1; i <= 4; i++) {
      ticker.advanceSeconds(5);
      assertThat(iterator.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      ticker.advanceMillis(10);
      first.observer.onResponse(FakeReadService.response(i * ROWS_PER_RESPONSE));
    }
    first.observer.onComplete();
    assertThat(iterator.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    assertThat(iterator.hasNext()).isFalse();

    assertThat(calls).hasSize(1);
    assertThat(first.controller.cancelled).isFalse();
  }

  @Test(timeout = 30_000)
  public void stopsReconnectingAfterTheMaximumNumberOfReconnects() {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_A, new Object(), 500_000_000.0);
    // Uses production default maxReconnectsPerStream = 2.
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "slow")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);

    List<Long> startRows = new ArrayList<>();
    long nextStartRow = 0;
    for (int attempt = 0; attempt < 3; attempt++) {
      assertThat(calls).hasSize(attempt + 1);
      ScriptedCall call = calls.get(attempt);
      call.observer.onStart(call.controller);
      call.observer.onResponse(FakeReadService.response(nextStartRow));
      nextStartRow += ROWS_PER_RESPONSE;
      ticker.advanceSeconds(5);
      call.observer.onResponse(FakeReadService.response(nextStartRow));
      nextStartRow += ROWS_PER_RESPONSE;
      ticker.advanceSeconds(5);
      call.observer.onResponse(FakeReadService.response(nextStartRow));
      nextStartRow += ROWS_PER_RESPONSE;
      for (int i = 0; i < 3; i++) {
        startRows.add((long) iterator.next().getStats().getProgress().getAtResponseStart());
      }
    }

    // Initial call plus at most maxReconnectsPerStream (2) reconnects; the 3rd call stays active
    // even after another slow window.
    assertThat(calls).hasSize(3);
    ScriptedCall third = calls.get(2);
    assertThat(third.controller.cancelled).isFalse();
    ticker.advanceSeconds(5);
    third.observer.onResponse(FakeReadService.response(nextStartRow));
    nextStartRow += ROWS_PER_RESPONSE;
    ticker.advanceSeconds(5);
    third.observer.onResponse(FakeReadService.response(nextStartRow));
    third.observer.onComplete();
    startRows.addAll(readAllStartRows(iterator));

    assertThat(calls).hasSize(3);
    assertThat(startRows).isEqualTo(expectedStartRows(11));
    assertThat(selector.getActiveStreams()).asList().containsExactly(0, 0, 0);
  }

  @Test(timeout = 60_000)
  public void movesAStreamMuchSlowerThanConcurrentSameSessionPeer() throws Exception {
    String slowStream = STREAM_PREFIX_A + "slow";
    String fastStream = STREAM_PREFIX_A + "fast";
    service.slowStreams.add(slowStream);
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE);
    // Start a fast peer in the same session so its measured rate becomes the session reference.
    StreamCombiningIterator fast =
        newIterator(
            ImmutableList.of(fastStream),
            100_000,
            4,
            Optional.of(selector),
            Optional.of(scaledConfig(stats)));
    Thread fastReader = startReader(fast);
    try {
      awaitSessionReference(stats, SESSION_A);
      StreamCombiningIterator slow =
          newIterator(
              ImmutableList.of(slowStream),
              100,
              1,
              Optional.of(selector),
              Optional.of(scaledConfig(stats)));

      assertThat(readAllStartRows(slow)).isEqualTo(expectedStartRows(100));

      List<Attempt> attempts = service.attemptsOf(slowStream);
      assertThat(attempts).hasSize(2);
      assertThat(attempts.get(1).channel).isNotEqualTo(attempts.get(0).channel);
      assertThat(service.attemptsOf(fastStream)).hasSize(1);
    } finally {
      fast.cancel();
      fastReader.join(5_000);
    }
  }

  @Test(timeout = 30_000)
  public void usesRecentlyFinishedSameSessionStreamAsReference() {
    FakeTicker ticker = new FakeTicker();
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    // Fast peer completes before the 10 s window (20 responses of 1 MB in 500 ms = 40 MB/s) and
    // retains its final throughput on close.
    List<ScriptedCall> peerCalls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> peerCallable =
        newScriptedCallable(peerCalls);
    StreamCombiningIterator peer =
        new StreamCombiningIterator(
            () -> peerCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "fast")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(peer);
    ScriptedCall peerCall = peerCalls.get(0);
    peerCall.observer.onStart(peerCall.controller);
    ByteString payload1Mb = ByteString.copyFrom(new byte[1_000_000]);
    peerCall.observer.onResponse(FakeReadService.response(0, payload1Mb));
    for (int i = 1; i <= SlowStreamReconnectConfig.DEFAULT_MIN_COMPLETED_STREAM_RESPONSES; i++) {
      assertThat(peer.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      ticker.advanceMillis(25);
      peerCall.observer.onResponse(FakeReadService.response(i * ROWS_PER_RESPONSE, payload1Mb));
    }
    peerCall.observer.onComplete();
    assertThat(peer.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    assertThat(peer.hasNext()).isFalse();
    assertThat(peerCalls).hasSize(1);

    // Late straggler starts 30 s after the peer finished (within 120 s retention) and reconnects.
    ticker.advanceSeconds(30);
    List<ScriptedCall> stragglerCalls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> stragglerCallable =
        newScriptedCallable(stragglerCalls);
    StreamCombiningIterator straggler =
        new StreamCombiningIterator(
            () -> stragglerCallable,
            ImmutableList.of(
                ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "straggler")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(straggler);
    ScriptedCall stragglerFirst = stragglerCalls.get(0);
    stragglerFirst.observer.onStart(stragglerFirst.controller);
    stragglerFirst.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    stragglerFirst.observer.onResponse(FakeReadService.response(10));
    ticker.advanceSeconds(5);
    stragglerFirst.observer.onResponse(FakeReadService.response(20));

    assertThat(stragglerCalls).hasSize(2);
    assertThat(stragglerCalls.get(1).channel).isNotEqualTo(stragglerFirst.channel);
    assertThat(stragglerCalls.get(1).request.getOffset()).isEqualTo(3 * ROWS_PER_RESPONSE);
  }

  @Test(timeout = 30_000)
  public void doesNotReconnectWhenAllStreamsInSessionAreSlow() {
    FakeTicker ticker = new FakeTicker();
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    List<ScriptedCall> calls0 = new CopyOnWriteArrayList<>();
    List<ScriptedCall> calls1 = new CopyOnWriteArrayList<>();
    StreamCombiningIterator stream0 =
        new StreamCombiningIterator(
            () -> newScriptedCallable(calls0),
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "0")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    StreamCombiningIterator stream1 =
        new StreamCombiningIterator(
            () -> newScriptedCallable(calls1),
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "1")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(stream0);
    iterators.add(stream1);
    ScriptedCall call0 = calls0.get(0);
    ScriptedCall call1 = calls1.get(0);
    call0.observer.onStart(call0.controller);
    call1.observer.onStart(call1.controller);

    // Both streams deliver at the same slow rate (~820 bytes/s); neither is 5x slower than its
    // peer.
    call0.observer.onResponse(FakeReadService.response(0));
    call1.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    call0.observer.onResponse(FakeReadService.response(10));
    call1.observer.onResponse(FakeReadService.response(10));
    ticker.advanceSeconds(5);
    call0.observer.onResponse(FakeReadService.response(20));
    call1.observer.onResponse(FakeReadService.response(20));
    call0.observer.onComplete();
    call1.observer.onComplete();

    assertThat(readAllStartRows(stream0)).isEqualTo(expectedStartRows(3));
    assertThat(readAllStartRows(stream1)).isEqualTo(expectedStartRows(3));
    assertThat(calls0).hasSize(1);
    assertThat(calls1).hasSize(1);
  }

  @Test(timeout = 30_000)
  public void doesNotReconnectSelectiveSlowSessionWhenAnotherSessionIsFast() {
    // Session B has a fast stream, while Session A (e.g. a selective-filter read) has two equally
    // slow streams. Per-session stats prevent Session B from triggering reconnects in Session A.
    FakeTicker ticker = new FakeTicker();
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_B, new Object(), 500_000_000.0);
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    List<ScriptedCall> calls0 = new CopyOnWriteArrayList<>();
    List<ScriptedCall> calls1 = new CopyOnWriteArrayList<>();
    StreamCombiningIterator first =
        new StreamCombiningIterator(
            () -> newScriptedCallable(calls0),
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "sel0")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    StreamCombiningIterator second =
        new StreamCombiningIterator(
            () -> newScriptedCallable(calls1),
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "sel1")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(first);
    iterators.add(second);
    ScriptedCall call0 = calls0.get(0);
    ScriptedCall call1 = calls1.get(0);
    call0.observer.onStart(call0.controller);
    call1.observer.onStart(call1.controller);

    call0.observer.onResponse(FakeReadService.response(0));
    call1.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    call0.observer.onResponse(FakeReadService.response(10));
    call1.observer.onResponse(FakeReadService.response(10));
    ticker.advanceSeconds(5);
    call0.observer.onResponse(FakeReadService.response(20));
    call1.observer.onResponse(FakeReadService.response(20));
    call0.observer.onComplete();
    call1.observer.onComplete();

    assertThat(readAllStartRows(first)).isEqualTo(expectedStartRows(3));
    assertThat(readAllStartRows(second)).isEqualTo(expectedStartRows(3));
    assertThat(calls0).hasSize(1);
    assertThat(calls1).hasSize(1);
  }

  @Test(timeout = 30_000)
  public void doesNotReconnectWithoutSameSessionPeers() {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "solo")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall first = calls.get(0);
    first.observer.onStart(first.controller);

    first.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(10));
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(20));
    first.observer.onComplete();

    assertThat(readAllStartRows(iterator)).isEqualTo(expectedStartRows(3));
    assertThat(calls).hasSize(1);
  }

  @Test(timeout = 60_000)
  public void skipsReconnectForSingleChannelPoolWithLeastLoadedAndRoundRobin() throws Exception {
    BigQueryReadClient singleChannelClient = createPooledClient(1);
    extraClients.add(singleChannelClient);
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    stats.recordActive(SESSION_A, new Object(), FAST_PEER_BYTES_PER_SECOND);

    // LEAST_LOADED with 1 channel.
    String streamLeastLoaded = STREAM_PREFIX_A + "single-ll";
    service.slowStreams.add(streamLeastLoaded);
    service.responsesPerStream.put(streamLeastLoaded, 15);
    ReadRowsChannelSelector singleSelector = new ReadRowsChannelSelector(1);
    StreamCombiningIterator llIterator =
        new StreamCombiningIterator(
            singleChannelClient,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(streamLeastLoaded)),
            1,
            0,
            Optional.of(singleSelector),
            Optional.of(scaledConfig(stats)));
    iterators.add(llIterator);
    assertThat(readAllStartRows(llIterator)).isEqualTo(expectedStartRows(15));
    assertThat(service.attemptsOf(streamLeastLoaded)).hasSize(1);

    // ROUND_ROBIN with 1 channel.
    String streamRoundRobin = STREAM_PREFIX_A + "single-rr";
    service.slowStreams.add(streamRoundRobin);
    service.responsesPerStream.put(streamRoundRobin, 15);
    StreamCombiningIterator rrIterator =
        new StreamCombiningIterator(
            singleChannelClient,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(streamRoundRobin)),
            1,
            0,
            Optional.empty(),
            Optional.of(scaledConfig(stats)));
    iterators.add(rrIterator);
    assertThat(readAllStartRows(rrIterator)).isEqualTo(expectedStartRows(15));
    assertThat(service.attemptsOf(streamRoundRobin)).hasSize(1);
  }

  @Test(timeout = 30_000)
  public void dropsStaleCallbacksOfReplacedCallAndPutsSlowChannelOnCooldown() throws Exception {
    // Drives callbacks directly with a fake clock so the replaced call can deliver late responses,
    // a retryable error, completion, and a late onStart after cancellation, and verifies cooldown.
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    // Channels 0 and 1 are busy so the stream starts on channel 2, which would otherwise be least
    // loaded again immediately after release.
    selector.acquire();
    selector.acquire();

    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_A, new Object(), 500_000_000.0);
    SlowStreamReconnectConfig config = scriptedConfig(stats, ticker, /* maxReconnects= */ 1);

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "0")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 1,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    assertThat(calls).hasSize(1);
    ScriptedCall first = calls.get(0);
    assertThat(first.channel).isEqualTo(2);
    first.observer.onStart(first.controller);
    assertThat(first.controller.requested).isEqualTo(4);

    // First response starts the window (startup latency excluded).
    first.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(10));
    ticker.advanceSeconds(5);
    // Ends the 10 s window (~820 bytes/s vs 500 MB/s reference): triggers reconnect.
    first.observer.onResponse(FakeReadService.response(20));

    assertThat(first.controller.cancelled).isTrue();
    assertThat(calls).hasSize(2);
    ScriptedCall second = calls.get(1);
    assertThat(second.request.getOffset()).isEqualTo(3 * ROWS_PER_RESPONSE);
    assertThat(second.channel).isNotEqualTo(first.channel);
    assertThat(selector.getActiveStreams()[first.channel]).isEqualTo(0);
    assertThat(selector.getActiveStreams()[second.channel]).isEqualTo(2);
    // Channel 2 is on cooldown even though it has 0 active streams.
    assertThat(selector.isCoolingDown(first.channel)).isTrue();
    int nextStreamChannel = selector.acquire();
    assertThat(nextStreamChannel).isNotEqualTo(first.channel);
    selector.release(nextStreamChannel);

    // Late callbacks from the cancelled call are ignored; a late onStart is cancelled immediately.
    ScriptedController lateController = new ScriptedController();
    first.observer.onStart(lateController);
    assertThat(lateController.cancelled).isTrue();
    first.observer.onResponse(FakeReadService.response(30));
    first.observer.onError(
        Status.INTERNAL
            .withDescription("Received unexpected EOS on DATA frame from server")
            .asRuntimeException());
    first.observer.onComplete();
    assertThat(calls).hasSize(2);

    second.observer.onStart(second.controller);
    List<Long> startRows = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      assertThat(iterator.hasNext()).isTrue();
      startRows.add((long) iterator.next().getStats().getProgress().getAtResponseStart());
    }
    // Consuming the buffered responses requests more from the replacement call.
    assertThat(second.controller.requested).isGreaterThan(0);
    second.observer.onResponse(FakeReadService.response(30));
    second.observer.onResponse(FakeReadService.response(40));
    second.observer.onComplete();
    startRows.addAll(readAllStartRows(iterator));

    assertThat(startRows).isEqualTo(expectedStartRows(5));
    assertThat(selector.getActiveStreams()).asList().containsExactly(1, 1, 0).inOrder();

    // After cooldown expires, channel 2 becomes eligible again.
    ticker.advanceSeconds(60);
    assertThat(selector.isCoolingDown(first.channel)).isFalse();
    assertThat(selector.acquire()).isEqualTo(first.channel);
  }

  @Test(timeout = 30_000)
  public void doesNotReconnectWhenResponsesIndicateServerThrottling() throws Exception {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_A, new Object(), 500_000_000.0);
    SlowStreamReconnectConfig config = scriptedConfig(stats, ticker, /* maxReconnects= */ 2);

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "0")),
            4,
            0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall first = calls.get(0);
    first.observer.onStart(first.controller);

    first.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    first.observer.onResponse(
        FakeReadService.response(10)
            .toBuilder()
            .setThrottleState(ThrottleState.newBuilder().setThrottlePercent(50))
            .build());
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(20));

    // Server throttling prevented a reconnect despite low throughput.
    assertThat(calls).hasSize(1);
    assertThat(first.controller.cancelled).isFalse();
    first.observer.onComplete();
    assertThat(readAllStartRows(iterator)).isEqualTo(expectedStartRows(3));
  }

  @Test(timeout = 30_000)
  public void doesNotReconnectAfterRecentlyFinishedPeerRetentionExpires() throws Exception {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(60), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.markFinished(SESSION_A, new Object(), OptionalDouble.of(500_000_000.0));
    // Advance beyond finished-stream retention so no peer reference remains.
    ticker.advanceSeconds(61);

    SlowStreamReconnectConfig config = scriptedConfig(stats, ticker, /* maxReconnects= */ 2);

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "0")),
            4,
            0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall first = calls.get(0);
    first.observer.onStart(first.controller);

    first.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(10));
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(20));

    assertThat(calls).hasSize(1);
    first.observer.onComplete();
    assertThat(readAllStartRows(iterator)).isEqualTo(expectedStartRows(3));
  }

  @Test(timeout = 30_000)
  public void lateTransportErrorFromReplacedCallDoesNotCoolDownNewChannelOrStopStream()
      throws Exception {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    // Channels 0 and 1 are busy so the stream starts on channel 2.
    selector.acquire();
    selector.acquire();

    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_A, new Object(), 500_000_000.0);
    SlowStreamReconnectConfig config = scriptedConfig(stats, ticker, /* maxReconnects= */ 1);

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "0")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 1,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall first = calls.get(0);
    assertThat(first.channel).isEqualTo(2);
    first.observer.onStart(first.controller);

    // Trigger slow-stream reconnect from channel 2 to a healthy replacement channel.
    first.observer.onResponse(FakeReadService.response(0));
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(10));
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(20));

    assertThat(calls).hasSize(2);
    ScriptedCall second = calls.get(1);
    assertThat(second.channel).isNotEqualTo(first.channel);
    assertThat(selector.isCoolingDown(first.channel)).isTrue();
    assertThat(selector.isCoolingDown(second.channel)).isFalse();

    // Late transport errors from the replaced call must not cool down the replacement channel,
    // release its slot, retry, or terminate the stream.
    first.observer.onError(Status.UNAVAILABLE.asRuntimeException());
    first.observer.onError(
        Status.INTERNAL
            .withDescription("Connection closed with unknown cause")
            .asRuntimeException());
    first.observer.onError(Status.DEADLINE_EXCEEDED.asRuntimeException());

    assertThat(calls).hasSize(2);
    assertThat(selector.isCoolingDown(second.channel)).isFalse();
    assertThat(selector.getActiveStreams()[second.channel]).isEqualTo(2);

    second.observer.onStart(second.controller);
    second.observer.onResponse(FakeReadService.response(30));
    second.observer.onComplete();
    assertThat(readAllStartRows(iterator)).isEqualTo(expectedStartRows(4));
    assertThat(selector.isCoolingDown(second.channel)).isFalse();
    assertThat(selector.getActiveStreams()).asList().containsExactly(1, 1, 0).inOrder();
  }

  @Test(timeout = 30_000)
  public void onStartDoesNotDeadlockWithConcurrentConsumerRequest() throws Exception {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    CountDownLatch inOnStart = new CountDownLatch(1);
    AtomicReference<Thread> consumerThreadRef = new AtomicReference<>();
    AtomicReference<Throwable> threadError = new AtomicReference<>();
    // Call #2 invokes onStart synchronously (like ReadRowsAttemptCallable.start() in production).
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        new ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>() {
          @Override
          public void call(
              ReadRowsRequest request,
              ResponseObserver<ReadRowsResponse> observer,
              ApiCallContext context) {
            ScriptedCall call =
                new ScriptedCall(
                    request, observer, ((GrpcCallContext) context).getChannelAffinity());
            calls.add(call);
            if (calls.size() == 2) {
              call.controller.onDisableAutoInboundFlowControl =
                  () -> {
                    inOnStart.countDown();
                    // Wait until the consumer thread holds Observer.this and blocks on
                    // controllerLock inside Observer.request().
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (System.nanoTime() < deadline) {
                      Thread consumer = consumerThreadRef.get();
                      if (consumer != null && consumer.getState() == Thread.State.BLOCKED) {
                        return;
                      }
                      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                    }
                  };
              observer.onStart(call.controller);
            }
          }
        };

    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_A, new Object(), 500_000_000.0);
    SlowStreamReconnectConfig config = scriptedConfig(stats, ticker, /* maxReconnects= */ 1);

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "0")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    ScriptedCall first = calls.get(0);
    first.observer.onStart(first.controller);

    List<Long> startRows = new ArrayList<>();
    first.observer.onResponse(FakeReadService.response(0));
    startRows.add((long) iterator.next().getStats().getProgress().getAtResponseStart());
    ticker.advanceSeconds(5);
    first.observer.onResponse(FakeReadService.response(10));
    startRows.add((long) iterator.next().getStats().getProgress().getAtResponseStart());
    ticker.advanceSeconds(5);

    Thread consumerThread =
        newDaemonThread(
            () -> {
              try {
                assertThat(inOnStart.await(5, TimeUnit.SECONDS)).isTrue();
                ReadRowsResponse response = iterator.next();
                startRows.add((long) response.getStats().getProgress().getAtResponseStart());
              } catch (Exception | AssertionError t) {
                threadError.compareAndSet(null, t);
              }
            });
    consumerThreadRef.set(consumerThread);
    Thread reconnectThread =
        newDaemonThread(
            () -> {
              try {
                first.observer.onResponse(FakeReadService.response(20));
              } catch (Exception | AssertionError t) {
                threadError.compareAndSet(null, t);
              }
            });
    consumerThread.start();
    reconnectThread.start();
    reconnectThread.join(2_000);
    consumerThread.join(2_000);

    assertThat(reconnectThread.isAlive()).isFalse();
    assertThat(consumerThread.isAlive()).isFalse();
    iterators.add(iterator);
    assertThat(threadError.get()).isNull();
    assertThat(calls).hasSize(2);

    ScriptedCall second = calls.get(1);
    assertThat(second.controller.requested).isEqualTo(1);
    second.observer.onResponse(FakeReadService.response(30));
    second.observer.onComplete();
    startRows.addAll(readAllStartRows(iterator));
    assertThat(startRows).isEqualTo(expectedStartRows(4));
  }

  @Test(timeout = 30_000)
  public void cancelRacingWithWindowPublishLeavesNoActiveStatsEntry() throws Exception {
    // Runs both a deterministic contention interleaving (cancel queued on controllerLock while
    // onResponse exits controllerLock) and repeated concurrent cancel-vs-onResponse races to
    // verify no active stats entry leaks after cancellation.
    for (int iteration = 0; iteration < 200; iteration++) {
      FakeTicker baseTicker = new FakeTicker();
      AtomicReference<StreamCombiningIterator> iteratorRef = new AtomicReference<>();
      AtomicReference<Thread> cancelThreadRef = new AtomicReference<>();
      AtomicInteger reads = new AtomicInteger();
      boolean triggerFromTicker = (iteration % 2 == 0);
      Ticker ticker =
          new Ticker() {
            @Override
            public long read() {
              long value = baseTicker.read();
              // On the 3rd response's ticker read (closing the 10 s window), queue cancel() on
              // controllerLock so it contends directly with maybeReconnect.
              if (triggerFromTicker && reads.incrementAndGet() == 4) {
                Thread cancelThread = newDaemonThread(() -> iteratorRef.get().cancel());
                cancelThreadRef.set(cancelThread);
                cancelThread.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (System.nanoTime() < deadline
                    && cancelThread.getState() != Thread.State.BLOCKED
                    && cancelThread.isAlive()) {
                  LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(100));
                }
              }
              return value;
            }
          };

      List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
      ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
          newScriptedCallable(calls);
      ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, baseTicker);
      ReadRowsThroughputStats stats =
          new ReadRowsThroughputStats(
              baseTicker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
      SlowStreamReconnectConfig config = scriptedConfig(stats, ticker, /* maxReconnects= */ 1);

      StreamCombiningIterator iterator =
          new StreamCombiningIterator(
              () -> scriptedCallable,
              ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "0")),
              /* bufferEntriesPerStream= */ 4,
              /* numRetries= */ 0,
              Optional.of(selector),
              Optional.of(config));
      iteratorRef.set(iterator);
      ScriptedCall first = calls.get(0);
      first.observer.onStart(first.controller);

      first.observer.onResponse(FakeReadService.response(0));
      baseTicker.advanceSeconds(5);
      first.observer.onResponse(FakeReadService.response(10));
      baseTicker.advanceSeconds(5);

      if (triggerFromTicker) {
        first.observer.onResponse(FakeReadService.response(20));
        Thread cancelThread = cancelThreadRef.get();
        assertThat(cancelThread).isNotNull();
        cancelThread.join(5_000);
        assertThat(cancelThread.isAlive()).isFalse();
      } else {
        // Consume the first two buffered responses so hasNext() wakes immediately on the 3rd
        // response right before maybeReconnect runs.
        assertThat(iterator.hasNext()).isTrue();
        iterator.next();
        assertThat(iterator.hasNext()).isTrue();
        iterator.next();
        CountDownLatch consumerReady = new CountDownLatch(1);
        Thread cancelOnResponse =
            newDaemonThread(
                () -> {
                  consumerReady.countDown();
                  if (iterator.hasNext()) {
                    iterator.cancel();
                  }
                });
        cancelOnResponse.start();
        assertThat(consumerReady.await(5, TimeUnit.SECONDS)).isTrue();
        first.observer.onResponse(FakeReadService.response(20));
        cancelOnResponse.join(5_000);
        assertThat(cancelOnResponse.isAlive()).isFalse();
      }

      assertThat(stats.medianExcluding(SESSION_A, new Object())).isNaN();
    }
  }

  @Test(timeout = 30_000)
  public void consumerBoundActiveWindowDoesNotPublishToSessionStatsOrTriggerPeerReconnect()
      throws Exception {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> consumerBoundCalls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> consumerBoundCallable =
        newScriptedCallable(consumerBoundCalls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    // Consumer-bound stream: consumer pauses 5 s between responses, then buffered frames arrive in
    // 1 ms (high apparent bytes/wait of ~64 MB/s, but waitFraction << 0.8).
    ByteString payload64Kb = ByteString.copyFrom(new byte[64_000]);
    StreamCombiningIterator consumerBound =
        new StreamCombiningIterator(
            () -> consumerBoundCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "cb")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(consumerBound);
    ScriptedCall cbCall = consumerBoundCalls.get(0);
    cbCall.observer.onStart(cbCall.controller);

    cbCall.observer.onResponse(FakeReadService.response(0, payload64Kb));
    ticker.advanceMillis(5_000);
    assertThat(consumerBound.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    ticker.advanceMillis(1);
    cbCall.observer.onResponse(FakeReadService.response(10, payload64Kb));
    ticker.advanceMillis(5_000);
    assertThat(consumerBound.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    ticker.advanceMillis(1);
    cbCall.observer.onResponse(FakeReadService.response(20, payload64Kb));

    // Must not publish its inflated rate to the session reference.
    assertThat(stats.medianExcluding(SESSION_A, new Object())).isNaN();

    // A healthy server-bound selective peer reading at ~5 MB/s (below the 20 MB/s floor) must not
    // be reconnected by the consumer-bound stream.
    List<ScriptedCall> peerCalls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> peerCallable =
        newScriptedCallable(peerCalls);
    ByteString payload1Mb = ByteString.copyFrom(new byte[1_000_000]);
    StreamCombiningIterator peer =
        new StreamCombiningIterator(
            () -> peerCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "peer")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(peer);
    ScriptedCall peerCall = peerCalls.get(0);
    peerCall.observer.onStart(peerCall.controller);

    peerCall.observer.onResponse(FakeReadService.response(0, payload1Mb));
    for (int i = 1; i <= 50; i++) {
      ticker.advanceMillis(200);
      peerCall.observer.onResponse(FakeReadService.response(i * ROWS_PER_RESPONSE, payload1Mb));
      if (i % 2 == 0) {
        assertThat(peer.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
        assertThat(peer.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      }
    }
    assertThat(peerCalls).hasSize(1);
    assertThat(peerCall.controller.cancelled).isFalse();
  }

  @Test(timeout = 30_000)
  public void consumerBoundCompletedStreamDoesNotPublishFinalWindowRate() throws Exception {
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "cb")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall call = calls.get(0);
    call.observer.onStart(call.controller);

    // 25 responses (>= minCompletedStreamResponses=20) with 40 ms server wait each (1000 ms total
    // >= minCompletedStreamWaitNanos=500 ms), but 160 ms consumer pause each -> waitFraction = 0.2.
    call.observer.onResponse(FakeReadService.response(0));
    for (int i = 1; i <= 25; i++) {
      ticker.advanceMillis(160);
      assertThat(iterator.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      ticker.advanceMillis(40);
      call.observer.onResponse(FakeReadService.response(i * ROWS_PER_RESPONSE));
    }
    call.observer.onComplete();
    assertThat(iterator.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    assertThat(iterator.hasNext()).isFalse();

    assertThat(stats.medianExcluding(SESSION_A, new Object())).isNaN();
  }

  @Test(timeout = 30_000)
  public void reconnectsVerySlowStreamWithLargeResponsesUsingDefaultThresholds() throws Exception {
    ByteString payload1Mb = ByteString.copyFrom(new byte[1_000_000]);

    // Case 1: 1 MB every 6 s (~167 KB/s; only 2 responses in 12 s, well below 20).
    FakeTicker ticker = new FakeTicker();
    List<ScriptedCall> calls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> scriptedCallable =
        newScriptedCallable(calls);
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    stats.recordActive(SESSION_A, new Object(), 100_000_000.0);
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            () -> scriptedCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "slow1")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector),
            Optional.of(config));
    iterators.add(iterator);
    ScriptedCall first = calls.get(0);
    first.observer.onStart(first.controller);

    first.observer.onResponse(FakeReadService.response(0, payload1Mb));
    ticker.advanceSeconds(6);
    first.observer.onResponse(FakeReadService.response(10, payload1Mb));
    assertThat(calls).hasSize(1);
    ticker.advanceSeconds(6);
    first.observer.onResponse(FakeReadService.response(20, payload1Mb));

    assertThat(calls).hasSize(2);
    assertThat(first.controller.cancelled).isTrue();
    assertThat(calls.get(1).channel).isNotEqualTo(first.channel);
    assertThat(calls.get(1).request.getOffset()).isEqualTo(3 * ROWS_PER_RESPONSE);

    // Case 2: 1 MB every 15 s (~67 KB/s; 1 response at 15 s must not discard and reset the window,
    // so the 2nd response at 30 s still triggers a reconnect).
    List<ScriptedCall> verySlowCalls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> verySlowCallable =
        newScriptedCallable(verySlowCalls);
    ReadRowsChannelSelector selector2 = new ReadRowsChannelSelector(POOL_SIZE, ticker);
    StreamCombiningIterator verySlowIterator =
        new StreamCombiningIterator(
            () -> verySlowCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "slow2")),
            /* bufferEntriesPerStream= */ 4,
            /* numRetries= */ 0,
            Optional.of(selector2),
            Optional.of(config));
    iterators.add(verySlowIterator);
    ScriptedCall verySlowFirst = verySlowCalls.get(0);
    verySlowFirst.observer.onStart(verySlowFirst.controller);

    verySlowFirst.observer.onResponse(FakeReadService.response(0, payload1Mb));
    ticker.advanceSeconds(15);
    verySlowFirst.observer.onResponse(FakeReadService.response(10, payload1Mb));
    assertThat(verySlowCalls).hasSize(1);
    ticker.advanceSeconds(15);
    verySlowFirst.observer.onResponse(FakeReadService.response(20, payload1Mb));

    assertThat(verySlowCalls).hasSize(2);
    assertThat(verySlowFirst.controller.cancelled).isTrue();
    assertThat(verySlowCalls.get(1).channel).isNotEqualTo(verySlowFirst.channel);
    assertThat(verySlowCalls.get(1).request.getOffset()).isEqualTo(3 * ROWS_PER_RESPONSE);
  }

  @Test(timeout = 30_000)
  public void shortCompletedStreamRequiresCompletedStreamMinimumResponses() throws Exception {
    FakeTicker ticker = new FakeTicker();
    ReadRowsThroughputStats stats =
        new ReadRowsThroughputStats(
            ticker, TimeUnit.SECONDS.toNanos(120), 16, 16, 16, TimeUnit.MINUTES.toNanos(10));
    SlowStreamReconnectConfig config =
        SlowStreamReconnectConfig.builder(stats).ticker(ticker).build();

    // 5 responses (< DEFAULT_MIN_COMPLETED_STREAM_RESPONSES = 20) over 1 s server-bound: skipped.
    List<ScriptedCall> shortCalls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> shortCallable =
        newScriptedCallable(shortCalls);
    StreamCombiningIterator shortStream =
        new StreamCombiningIterator(
            () -> shortCallable,
            ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "short")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(new ReadRowsChannelSelector(POOL_SIZE, ticker)),
            Optional.of(config));
    iterators.add(shortStream);
    ScriptedCall shortCall = shortCalls.get(0);
    shortCall.observer.onStart(shortCall.controller);
    shortCall.observer.onResponse(FakeReadService.response(0));
    for (int i = 1; i <= 5; i++) {
      assertThat(shortStream.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      ticker.advanceMillis(200);
      shortCall.observer.onResponse(FakeReadService.response(i * ROWS_PER_RESPONSE));
    }
    shortCall.observer.onComplete();
    assertThat(shortStream.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    assertThat(shortStream.hasNext()).isFalse();
    assertThat(stats.medianExcluding(SESSION_A, new Object())).isNaN();

    // 20 responses (== DEFAULT_MIN_COMPLETED_STREAM_RESPONSES) over 1 s server-bound: retained.
    List<ScriptedCall> fullShortCalls = new CopyOnWriteArrayList<>();
    ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> fullShortCallable =
        newScriptedCallable(fullShortCalls);
    StreamCombiningIterator fullShortStream =
        new StreamCombiningIterator(
            () -> fullShortCallable,
            ImmutableList.of(
                ReadRowsRequest.newBuilder().setReadStream(STREAM_PREFIX_A + "short-ok")),
            /* bufferEntriesPerStream= */ 1,
            /* numRetries= */ 0,
            Optional.of(new ReadRowsChannelSelector(POOL_SIZE, ticker)),
            Optional.of(config));
    iterators.add(fullShortStream);
    ScriptedCall fullShortCall = fullShortCalls.get(0);
    fullShortCall.observer.onStart(fullShortCall.controller);
    fullShortCall.observer.onResponse(FakeReadService.response(0));
    for (int i = 1; i <= SlowStreamReconnectConfig.DEFAULT_MIN_COMPLETED_STREAM_RESPONSES; i++) {
      assertThat(fullShortStream.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      ticker.advanceMillis(50);
      fullShortCall.observer.onResponse(FakeReadService.response(i * ROWS_PER_RESPONSE));
    }
    fullShortCall.observer.onComplete();
    assertThat(fullShortStream.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
    assertThat(fullShortStream.hasNext()).isFalse();
    assertThat(stats.medianExcluding(SESSION_A, new Object())).isGreaterThan(0.0);
  }

  @Test(timeout = 30_000)
  public void readRowsHelperUsesThroughputStatsOnlyWhenSlowStreamReconnectIsEnabled()
      throws Exception {
    ReadRowsThroughputStats stats = new ReadRowsThroughputStats();
    ReadRowsChannelSelector selector = new ReadRowsChannelSelector(POOL_SIZE);
    BigQueryClientFactory clientFactory = mock(BigQueryClientFactory.class);
    when(clientFactory.getBigQueryReadClient()).thenReturn(client);
    when(clientFactory.getReadRowsChannelSelector()).thenReturn(selector);
    when(clientFactory.getReadRowsThroughputStats()).thenReturn(stats);

    // Off by default: does not touch throughput stats or channel selector.
    String defaultStream = STREAM_PREFIX_A + "helper-off";
    service.responsesPerStream.put(defaultStream, 5);
    try (ReadRowsHelper helper =
        new ReadRowsHelper(
            clientFactory,
            ReadRowsRequest.newBuilder().setReadStream(defaultStream),
            new ReadRowsHelper.Options(
                /* maxReadRowsRetries= */ 0,
                Optional.empty(),
                /* backgroundParsingThreads= */ 0,
                /* prebufferResponses= */ 1),
            Optional.empty())) {
      assertThat(ImmutableList.copyOf(helper.readRows())).hasSize(5);
    }
    verify(clientFactory, never()).getReadRowsThroughputStats();
    verify(clientFactory, never()).getReadRowsChannelSelector();

    // Enabled with ROUND_ROBIN: fetches throughput stats without forcing LEAST_LOADED selector.
    String enabledRrStream = STREAM_PREFIX_A + "helper-on-rr";
    service.responsesPerStream.put(enabledRrStream, 5);
    try (ReadRowsHelper helper =
        new ReadRowsHelper(
            clientFactory,
            ReadRowsRequest.newBuilder().setReadStream(enabledRrStream),
            new ReadRowsHelper.Options(
                /* maxReadRowsRetries= */ 0,
                Optional.empty(),
                /* backgroundParsingThreads= */ 0,
                /* prebufferResponses= */ 1,
                ReadRowsChannelSelection.ROUND_ROBIN,
                /* readRowsSlowStreamReconnect= */ true),
            Optional.empty())) {
      assertThat(ImmutableList.copyOf(helper.readRows())).hasSize(5);
    }
    verify(clientFactory).getReadRowsThroughputStats();
    verify(clientFactory, never()).getReadRowsChannelSelector();

    // Enabled with LEAST_LOADED: fetches both selector and throughput stats.
    String enabledLlStream = STREAM_PREFIX_A + "helper-on-ll";
    service.responsesPerStream.put(enabledLlStream, 5);
    try (ReadRowsHelper helper =
        new ReadRowsHelper(
            clientFactory,
            ReadRowsRequest.newBuilder().setReadStream(enabledLlStream),
            new ReadRowsHelper.Options(
                /* maxReadRowsRetries= */ 0,
                Optional.empty(),
                /* backgroundParsingThreads= */ 0,
                /* prebufferResponses= */ 1,
                ReadRowsChannelSelection.LEAST_LOADED,
                /* readRowsSlowStreamReconnect= */ true),
            Optional.empty())) {
      assertThat(ImmutableList.copyOf(helper.readRows())).hasSize(5);
    }
    verify(clientFactory).getReadRowsChannelSelector();
    assertThat(selector.getActiveStreams()).asList().containsExactly(0, 0, 0);
  }

  private static ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse> newScriptedCallable(
      List<ScriptedCall> calls) {
    return new ServerStreamingCallable<ReadRowsRequest, ReadRowsResponse>() {
      @Override
      public void call(
          ReadRowsRequest request,
          ResponseObserver<ReadRowsResponse> observer,
          ApiCallContext context) {
        calls.add(
            new ScriptedCall(request, observer, ((GrpcCallContext) context).getChannelAffinity()));
      }
    };
  }

  private static SlowStreamReconnectConfig scriptedConfig(
      ReadRowsThroughputStats stats, Ticker ticker, int maxReconnects) {
    return SlowStreamReconnectConfig.builder(stats)
        .maxReconnectsPerStream(maxReconnects)
        .ticker(ticker)
        .build();
  }

  private static final class FakeTicker extends Ticker {
    private final AtomicLong nanos = new AtomicLong();

    @Override
    public long read() {
      return nanos.get();
    }

    void advanceSeconds(long seconds) {
      nanos.addAndGet(TimeUnit.SECONDS.toNanos(seconds));
    }

    void advanceMillis(long millis) {
      nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
  }

  private static final class ScriptedController implements StreamController {
    volatile int requested;
    volatile boolean cancelled;
    volatile Runnable onDisableAutoInboundFlowControl;

    @Override
    public void cancel() {
      cancelled = true;
    }

    @Override
    public void disableAutoInboundFlowControl() {
      // No-op unless a test registers a hook to synchronize with onStart.
      Runnable hook = onDisableAutoInboundFlowControl;
      if (hook != null) {
        hook.run();
      }
    }

    @Override
    public void request(int count) {
      requested += count;
    }
  }

  private static final class ScriptedCall {
    final ReadRowsRequest request;
    final ResponseObserver<ReadRowsResponse> observer;
    final int channel;
    final ScriptedController controller = new ScriptedController();

    ScriptedCall(
        ReadRowsRequest request, ResponseObserver<ReadRowsResponse> observer, Integer channel) {
      this.request = request;
      this.observer = observer;
      this.channel = channel;
    }
  }

  /**
   * Thresholds scaled down for in-process channel-pool tests: 300 ms windows, slow below 5 MB/s
   * (slow test channels deliver ~2.2 MB/s with 128 KB payloads at 60 ms intervals; fast channels
   * deliver ~65 MB/s at 2 ms intervals).
   */
  private static SlowStreamReconnectConfig scaledConfig(ReadRowsThroughputStats stats) {
    return SlowStreamReconnectConfig.builder(stats)
        .windowNanos(TimeUnit.MILLISECONDS.toNanos(300))
        .minWindowResponses(2)
        .minCompletedStreamResponses(3)
        .minWaitFraction(0.5)
        .slowBytesPerSecond(5_000_000.0)
        .minCompletedStreamWaitNanos(TimeUnit.MILLISECONDS.toNanos(15))
        .build();
  }

  private static void awaitSessionReference(ReadRowsThroughputStats stats, String sessionId) {
    Object probeKey = new Object();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      if (!Double.isNaN(stats.medianExcluding(sessionId, probeKey))) {
        return;
      }
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
    }
    assertThat(stats.medianExcluding(sessionId, probeKey)).isNotNaN();
  }

  private StreamCombiningIterator newIterator(
      List<String> streamNames,
      int responsesPerStream,
      int bufferEntriesPerStream,
      Optional<ReadRowsChannelSelector> selector,
      Optional<SlowStreamReconnectConfig> slowStreamReconnect) {
    List<ReadRowsRequest.Builder> requests = new ArrayList<>();
    for (String streamName : streamNames) {
      service.responsesPerStream.put(streamName, responsesPerStream);
      requests.add(ReadRowsRequest.newBuilder().setReadStream(streamName));
    }
    StreamCombiningIterator iterator =
        new StreamCombiningIterator(
            client,
            requests,
            bufferEntriesPerStream,
            /* numRetries= */ 0,
            selector,
            slowStreamReconnect);
    iterators.add(iterator);
    return iterator;
  }

  private static Thread newDaemonThread(Runnable runnable) {
    Thread thread = new Thread(runnable);
    thread.setDaemon(true);
    return thread;
  }

  private static Thread startReader(StreamCombiningIterator iterator) {
    Thread thread =
        newDaemonThread(
            () -> {
              try {
                while (iterator.hasNext()) {
                  iterator.next();
                }
              } catch (RuntimeException e) {
                // Cancelled at the end of the test.
              }
            });
    thread.start();
    return thread;
  }

  /** Reads all responses and returns the first row of each, taken from its progress field. */
  private static List<Long> readAllStartRows(StreamCombiningIterator iterator) {
    List<Long> startRows = new ArrayList<>();
    while (iterator.hasNext()) {
      ReadRowsResponse response = iterator.next();
      assertThat(response.getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      startRows.add((long) response.getStats().getProgress().getAtResponseStart());
    }
    return startRows;
  }

  private static List<Long> expectedStartRows(int responses) {
    List<Long> rows = new ArrayList<>();
    for (int i = 0; i < responses; i++) {
      rows.add(i * ROWS_PER_RESPONSE);
    }
    return rows;
  }

  static final class Attempt {
    final int channel;
    final long offset;

    Attempt(int channel, long offset) {
      this.channel = channel;
      this.offset = offset;
    }

    @Override
    public String toString() {
      return "{channel=" + channel + ", offset=" + offset + "}";
    }
  }

  /**
   * Fake Read API that serves rows from the requested offset in responses of ROWS_PER_RESPONSE
   * rows. Each response records its first row in its progress field. The channel of the first call
   * of a stream named in slowStreams becomes slow, and responses on slow channels are sent
   * SLOW_DELAY_MILLIS apart instead of FAST_DELAY_MILLIS.
   */
  private static class FakeReadService extends BigQueryReadImplBase {
    final Set<String> slowStreams = ConcurrentHashMap.newKeySet();
    final Map<String, Integer> responsesPerStream = new ConcurrentHashMap<>();
    private final Set<Integer> slowChannels = ConcurrentHashMap.newKeySet();
    private final Map<String, List<Attempt>> attemptsByStream = new ConcurrentHashMap<>();
    private final CountDownLatch stopLatch = new CountDownLatch(1);
    private final ExecutorService senders =
        Executors.newCachedThreadPool(
            StreamCombiningIteratorSlowStreamReconnectTest::newDaemonThread);

    @Override
    public void readRows(
        ReadRowsRequest request, StreamObserver<ReadRowsResponse> responseObserver) {
      String streamName = request.getReadStream();
      int channel = Integer.parseInt(CHANNEL_CONTEXT_KEY.get());
      List<Attempt> attempts =
          attemptsByStream.computeIfAbsent(streamName, ignored -> new CopyOnWriteArrayList<>());
      if (attempts.isEmpty() && slowStreams.contains(streamName)) {
        slowChannels.add(channel);
      }
      attempts.add(new Attempt(channel, request.getOffset()));
      assertThat(request.getOffset() % ROWS_PER_RESPONSE).isEqualTo(0);
      ServerCallStreamObserver<ReadRowsResponse> observer =
          (ServerCallStreamObserver<ReadRowsResponse>) responseObserver;
      int total = responsesPerStream.get(streamName);
      senders.execute(
          () -> {
            try {
              for (long i = request.getOffset() / ROWS_PER_RESPONSE; i < total; i++) {
                long delay = slowChannels.contains(channel) ? SLOW_DELAY_MILLIS : FAST_DELAY_MILLIS;
                if (delay > 0 && stopLatch.await(delay, TimeUnit.MILLISECONDS)) {
                  return;
                }
                if (observer.isCancelled()) {
                  return;
                }
                observer.onNext(response(i * ROWS_PER_RESPONSE, IN_PROCESS_PAYLOAD));
              }
              observer.onCompleted();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
              // Cancelled by the client while sending.
            }
          });
    }

    private static ReadRowsResponse response(long startRow) {
      return response(startRow, PAYLOAD);
    }

    private static ReadRowsResponse response(long startRow, ByteString payload) {
      return ReadRowsResponse.newBuilder()
          .setRowCount(ROWS_PER_RESPONSE)
          .setArrowRecordBatch(
              ArrowRecordBatch.newBuilder()
                  .setSerializedRecordBatch(payload)
                  .setRowCount(ROWS_PER_RESPONSE))
          .setStats(
              StreamStats.newBuilder()
                  .setProgress(StreamStats.Progress.newBuilder().setAtResponseStart(startRow)))
          .build();
    }

    List<Attempt> attemptsOf(String streamName) {
      List<Attempt> attempts = attemptsByStream.get(streamName);
      assertThat(attempts).isNotNull();
      return attempts;
    }

    void stop() {
      stopLatch.countDown();
      senders.shutdownNow();
    }
  }
}
