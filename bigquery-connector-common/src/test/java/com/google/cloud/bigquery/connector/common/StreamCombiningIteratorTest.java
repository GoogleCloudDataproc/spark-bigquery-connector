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

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.auth.Credentials;
import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.BigQueryReadGrpc.BigQueryReadImplBase;
import com.google.cloud.bigquery.storage.v1.BigQueryReadSettings;
import com.google.cloud.bigquery.storage.v1.ReadRowsRequest;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.common.collect.ImmutableList;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.net.URI;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Reads from a fake Read API served in-process, with streams that fail with a retryable error, to
 * check that the iterator keeps requesting responses from the retried streams.
 */
public class StreamCombiningIteratorTest {

  private static final String STREAM = "projects/p/locations/us/sessions/s/streams/0";
  private static final String SESSION = "projects/p/locations/us/sessions/s";
  private static final Metadata.Key<String> IDENTITY_TOKEN_HEADER =
      Metadata.Key.of("x-bigquerystorage-api-token", Metadata.ASCII_STRING_MARSHALLER);
  private static final long ROWS_PER_RESPONSE = 10;
  private static final long TIMEOUT_SECONDS = 10;

  private final FakeReadService service = new FakeReadService();
  private final List<String> receivedIdentityTokens = new CopyOnWriteArrayList<>();
  private String serverName;
  private Server server;
  private BigQueryReadClient client;
  private StreamCombiningIterator iterator;

  @Before
  public void setUp() throws Exception {
    serverName = InProcessServerBuilder.generateName();
    ServerInterceptor captureTokenHeader =
        new ServerInterceptor() {
          @Override
          public <Q, R> ServerCall.Listener<Q> interceptCall(
              ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
            String token = headers.get(IDENTITY_TOKEN_HEADER);
            if (token != null) {
              receivedIdentityTokens.add(token);
            }
            return next.startCall(call, headers);
          }
        };
    // Default executors, so that callbacks run on other threads as with the Netty transport.
    server =
        InProcessServerBuilder.forName(serverName)
            .addService(ServerInterceptors.intercept(service, captureTokenHeader))
            .build()
            .start();

    client = createReadClient(Optional.empty(), Optional.empty());
  }

  private BigQueryReadClient createReadClient(
      Optional<String> transportEndpoint, Optional<String> universeDomain) throws Exception {
    InstantiatingGrpcChannelProvider.Builder transportBuilder =
        BigQueryReadSettings.defaultGrpcTransportProviderBuilder()
            .setChannelConfigurator(ignored -> InProcessChannelBuilder.forName(serverName));
    transportEndpoint.ifPresent(transportBuilder::setEndpoint);
    // Set GAX's own ReadRows maxAttempts to 1 so retryable INTERNAL errors reach
    // StreamCombiningIterator.Observer.onError rather than being retried inside GAX.
    BigQueryReadSettings.Builder settingsBuilder =
        BigQueryReadSettings.newBuilder().setTransportChannelProvider(transportBuilder.build());
    if (universeDomain.isPresent()) {
      String domain = universeDomain.get();
      settingsBuilder
          .setUniverseDomain(domain)
          .setCredentialsProvider(FixedCredentialsProvider.create(credentialsForUniverse(domain)));
    } else {
      settingsBuilder.setCredentialsProvider(NoCredentialsProvider.create());
    }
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
    if (iterator != null) {
      iterator.cancel();
    }
    client.close();
    client.awaitTermination(5, TimeUnit.SECONDS);
    server.shutdownNow();
    server.awaitTermination(5, TimeUnit.SECONDS);
  }

  @Test(timeout = 30_000)
  public void readsTheRetriedStreamWhenTheFirstAttemptFailsBeforeAnyResponse() throws Exception {
    service.attempts.add(responseObserver -> responseObserver.onError(retryableError()));
    service.attempts.add(responseObserver -> sendAndComplete(responseObserver, 10));
    iterator = newIterator(/* bufferEntriesPerStream= */ 4);

    assertThat(readAll()).isEqualTo(10);
    assertThat(service.offsets).containsExactly(0L, 0L).inOrder();
  }

  @Test(timeout = 30_000)
  public void readsTheRetriedStreamWhenTheFirstAttemptFailsAfterConsumedResponses()
      throws Exception {
    CountDownLatch consumed = new CountDownLatch(1);
    service.attempts.add(
        responseObserver -> {
          send(responseObserver, 3);
          await(consumed);
          responseObserver.onError(retryableError());
        });
    service.attempts.add(responseObserver -> sendAndComplete(responseObserver, 10));
    iterator = newIterator(/* bufferEntriesPerStream= */ 8);

    for (int i = 0; i < 3; i++) {
      assertThat(iterator.hasNext()).isTrue();
      iterator.next();
    }
    consumed.countDown();

    assertThat(readAll()).isEqualTo(10);
    assertThat(service.offsets).containsExactly(0L, 3 * ROWS_PER_RESPONSE).inOrder();
  }

  @Test(timeout = 30_000)
  public void attachesIdentityTokenForValidStreamOnDefaultAndGoogleEndpoints() throws Exception {
    for (Optional<String> endpoint :
        ImmutableList.of(
            Optional.<String>empty(),
            Optional.of("us-bigquerystorage.googleapis.com:443"),
            Optional.of("US-BIGQUERYSTORAGE.GOOGLEAPIS.COM:443"),
            Optional.of("bigquerystorage-mypsc.p.googleapis.com:443"))) {
      receivedIdentityTokens.clear();
      List<String> requestedAudiences = new CopyOnWriteArrayList<>();
      service.attempts.add(responseObserver -> sendAndComplete(responseObserver, 1));
      try (BigQueryReadClient testClient = createReadClient(endpoint, Optional.empty())) {
        iterator =
            new StreamCombiningIterator(
                testClient,
                ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM)),
                /* bufferEntriesPerStream= */ 4,
                /* numRetries= */ 0,
                Optional.empty(),
                audience -> {
                  requestedAudiences.add(audience);
                  return Optional.of("vm-token-for-" + audience);
                });

        assertThat(readAll()).isEqualTo(1);
        assertThat(requestedAudiences).containsExactly(SESSION);
        assertThat(receivedIdentityTokens).containsExactly("vm-token-for-" + SESSION);
      }
    }
  }

  @Test(timeout = 30_000)
  public void omitsIdentityTokenForInvalidStreamNames() {
    for (String invalidStream :
        ImmutableList.of(
            "https://target.example.com",
            "https://target.example.com/streams/0",
            "projects/p/locations/us/sessions/s",
            "projects/p/locations/us/sessions/s/streams/",
            "projects/p/locations/us/sessions/s/streams/0/extra",
            "projects/p/locations/us/sessions/s with space/streams/0")) {
      receivedIdentityTokens.clear();
      List<String> requestedAudiences = new CopyOnWriteArrayList<>();
      service.attempts.add(responseObserver -> sendAndComplete(responseObserver, 1));
      iterator =
          new StreamCombiningIterator(
              client,
              ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(invalidStream)),
              /* bufferEntriesPerStream= */ 4,
              /* numRetries= */ 0,
              Optional.empty(),
              audience -> {
                requestedAudiences.add(audience);
                return Optional.of("vm-token");
              });

      assertThat(readAll()).isEqualTo(1);
      assertThat(requestedAudiences).isEmpty();
      assertThat(receivedIdentityTokens).isEmpty();
    }
  }

  @Test(timeout = 30_000)
  public void omitsIdentityTokenForNonGoogleClientEndpointsAndCustomUniverseDomain()
      throws Exception {
    for (BigQueryReadClient testClient :
        ImmutableList.of(
            createReadClient(Optional.of("custom.example.com:443"), Optional.empty()),
            createReadClient(Optional.of("googleapis.com.example.com:443"), Optional.empty()),
            createReadClient(Optional.of("localhost:9999"), Optional.empty()),
            createReadClient(Optional.empty(), Optional.of("example.com")))) {
      try (BigQueryReadClient closableClient = testClient) {
        receivedIdentityTokens.clear();
        List<String> requestedAudiences = new CopyOnWriteArrayList<>();
        service.attempts.add(responseObserver -> sendAndComplete(responseObserver, 1));
        iterator =
            new StreamCombiningIterator(
                closableClient,
                ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM)),
                /* bufferEntriesPerStream= */ 4,
                /* numRetries= */ 0,
                Optional.empty(),
                audience -> {
                  requestedAudiences.add(audience);
                  return Optional.of("vm-token");
                });

        assertThat(readAll()).isEqualTo(1);
        assertThat(requestedAudiences).isEmpty();
        assertThat(receivedIdentityTokens).isEmpty();
      }
    }
  }

  private static Credentials credentialsForUniverse(String universeDomain) {
    return new Credentials() {
      @Override
      public String getAuthenticationType() {
        return "Test";
      }

      @Override
      public Map<String, List<String>> getRequestMetadata(URI uri) {
        return Collections.emptyMap();
      }

      @Override
      public boolean hasRequestMetadata() {
        return false;
      }

      @Override
      public boolean hasRequestMetadataOnly() {
        return true;
      }

      @Override
      public void refresh() {}

      @Override
      public String getUniverseDomain() {
        return universeDomain;
      }
    };
  }

  @Test
  public void resolveClientEndpointFailsClosedWhenSettingsAreMissing() {
    assertThat(StreamCombiningIterator.resolveClientEndpoint(null)).isNull();
    BigQueryReadClient stubBackedClient = BigQueryReadClient.create(client.getStub());
    assertThat(StreamCombiningIterator.resolveClientEndpoint(stubBackedClient)).isNull();
    assertThat(
            StreamCombiningIterator.isTrustedIdentityTokenEndpoint(
                StreamCombiningIterator.resolveClientEndpoint(stubBackedClient)))
        .isFalse();
  }

  @Test
  public void isTrustedIdentityTokenEndpointValidation() {
    for (String trusted :
        ImmutableList.of(
            "bigquerystorage.googleapis.com:443",
            "bigquerystorage.mtls.googleapis.com:443",
            "us-bigquerystorage.googleapis.com:443",
            "US-BIGQUERYSTORAGE.GOOGLEAPIS.COM:443",
            "bigquerystorage-mypsc.p.googleapis.com:443")) {
      assertThat(StreamCombiningIterator.isTrustedIdentityTokenEndpoint(trusted)).isTrue();
    }

    assertThat(StreamCombiningIterator.isTrustedIdentityTokenEndpoint(null)).isFalse();
    for (String untrusted :
        ImmutableList.of(
            "",
            "custom.example.com:443",
            "googleapis.com.example.com:443",
            "user@bigquerystorage.googleapis.com:443",
            "https://bigquerystorage.googleapis.com:443",
            "bigquerystorage.googleapis.com:0",
            "bigquerystorage.googleapis.com:70000",
            "bigquerystorage.googleapis.com:+443",
            ".googleapis.com:443",
            "-bad.googleapis.com:443",
            "bad-.googleapis.com:443",
            "a..googleapis.com:443",
            " us-bigquerystorage.googleapis.com:443",
            "us-bigquerystorage.googleapis.com:443 ",
            "localhost:9999")) {
      assertThat(StreamCombiningIterator.isTrustedIdentityTokenEndpoint(untrusted)).isFalse();
    }
  }

  private StreamCombiningIterator newIterator(int bufferEntriesPerStream) {
    return new StreamCombiningIterator(
        client,
        ImmutableList.of(ReadRowsRequest.newBuilder().setReadStream(STREAM)),
        bufferEntriesPerStream,
        /* numRetries= */ 1);
  }

  /** Reads the remaining responses, checks their row counts, and returns how many there were. */
  private int readAll() {
    int responses = 0;
    while (iterator.hasNext()) {
      assertThat(iterator.next().getRowCount()).isEqualTo(ROWS_PER_RESPONSE);
      responses++;
    }
    return responses;
  }

  private static void send(StreamObserver<ReadRowsResponse> responseObserver, int responses) {
    for (int i = 0; i < responses; i++) {
      responseObserver.onNext(ReadRowsResponse.newBuilder().setRowCount(ROWS_PER_RESPONSE).build());
    }
  }

  private static void sendAndComplete(
      StreamObserver<ReadRowsResponse> responseObserver, int responses) {
    send(responseObserver, responses);
    responseObserver.onCompleted();
  }

  private static RuntimeException retryableError() {
    return Status.INTERNAL
        .withDescription("Received unexpected EOS on DATA frame from server")
        .asRuntimeException();
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Timed out waiting for the test to proceed");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private interface Attempt {
    void run(StreamObserver<ReadRowsResponse> responseObserver);
  }

  /** Fake Read API that runs the next scripted attempt for each ReadRows call. */
  private static class FakeReadService extends BigQueryReadImplBase {
    final List<Attempt> attempts = new CopyOnWriteArrayList<>();
    final List<Long> offsets = new CopyOnWriteArrayList<>();

    @Override
    public void readRows(
        ReadRowsRequest request, StreamObserver<ReadRowsResponse> responseObserver) {
      int attempt = offsets.size();
      offsets.add(request.getOffset());
      attempts.get(attempt).run(responseObserver);
    }
  }
}
