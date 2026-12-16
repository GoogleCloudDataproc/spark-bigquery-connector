/*
 * Copyright 2018 Google Inc. All Rights Reserved.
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

import static java.util.Objects.requireNonNull;

import com.google.cloud.bigquery.storage.v1.BigQueryReadClient;
import com.google.cloud.bigquery.storage.v1.ReadRowsRequest;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.common.collect.ImmutableList;
import java.io.Serializable;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ReadRowsHelper implements AutoCloseable {
  private static final Logger logger = LoggerFactory.getLogger(ReadRowsHelper.class);
  private final Options options;
  private final Optional<BigQueryStorageReadRowsTracer> bigQueryStorageReadRowsTracer;

  public static final class Options implements Serializable {
    private static final long serialVersionUID = 1424573701386718509L;
    private final int maxReadRowsRetries;
    private final String nullableEndpoint;
    private final int backgroundParsingThreads;
    private final int prebufferResponses;
    private final ReadRowsChannelSelection readRowsChannelSelection;
    private final boolean readRowsSlowStreamReconnect;

    public Options(
        int maxReadRowsRetries,
        Optional<String> endpoint,
        int backgroundParsingThreads,
        int prebufferResponses) {
      this(
          maxReadRowsRetries,
          endpoint,
          backgroundParsingThreads,
          prebufferResponses,
          ReadRowsChannelSelection.ROUND_ROBIN,
          false);
    }

    public Options(
        int maxReadRowsRetries,
        Optional<String> endpoint,
        int backgroundParsingThreads,
        int prebufferResponses,
        ReadRowsChannelSelection readRowsChannelSelection) {
      this(
          maxReadRowsRetries,
          endpoint,
          backgroundParsingThreads,
          prebufferResponses,
          readRowsChannelSelection,
          false);
    }

    public Options(
        int maxReadRowsRetries,
        Optional<String> endpoint,
        int backgroundParsingThreads,
        int prebufferResponses,
        ReadRowsChannelSelection readRowsChannelSelection,
        boolean readRowsSlowStreamReconnect) {
      this.maxReadRowsRetries = maxReadRowsRetries;
      this.nullableEndpoint = endpoint.orElse(null);
      this.backgroundParsingThreads = backgroundParsingThreads;
      this.prebufferResponses = prebufferResponses;
      this.readRowsChannelSelection =
          requireNonNull(readRowsChannelSelection, "readRowsChannelSelection cannot be null");
      this.readRowsSlowStreamReconnect = readRowsSlowStreamReconnect;
    }

    public int getMaxReadRowsRetries() {
      return maxReadRowsRetries;
    }

    public Optional<String> getEndpoint() {
      return Optional.ofNullable(nullableEndpoint);
    }

    public int numBackgroundThreads() {
      return backgroundParsingThreads;
    }

    public int numPrebufferResponses() {
      return prebufferResponses;
    }

    /**
     * Returns how ReadRows calls are assigned to channels. {@link
     * ReadRowsChannelSelection#LEAST_LOADED} is experimental and off by default, see {@link
     * ReadRowsChannelSelection}.
     */
    public ReadRowsChannelSelection getReadRowsChannelSelection() {
      return readRowsChannelSelection;
    }

    /**
     * Returns whether slow ReadRows streams are cancelled and resumed on another channel. This
     * option is experimental and off by default, intentionally not in the public documentation for
     * now, and may change or be removed in a future release.
     */
    public boolean isReadRowsSlowStreamReconnectEnabled() {
      return readRowsSlowStreamReconnect;
    }
  }

  private final BigQueryClientFactory bigQueryReadClientFactory;
  private final List<ReadRowsRequest.Builder> requests;
  private StreamCombiningIterator incomingStream;

  public ReadRowsHelper(
      BigQueryClientFactory bigQueryReadClientFactory,
      ReadRowsRequest.Builder request,
      Options options,
      Optional<BigQueryStorageReadRowsTracer> bigQueryStorageReadRowsTracer) {
    this.bigQueryReadClientFactory =
        requireNonNull(bigQueryReadClientFactory, "bigQueryReadClientFactory cannot be null");
    this.requests = ImmutableList.of(requireNonNull(request, "request cannot be null"));
    this.options = options;
    this.bigQueryStorageReadRowsTracer = bigQueryStorageReadRowsTracer;
  }

  public ReadRowsHelper(
      BigQueryClientFactory bigQueryReadClientFactory,
      List<ReadRowsRequest.Builder> requests,
      Options options) {
    this.bigQueryReadClientFactory =
        requireNonNull(bigQueryReadClientFactory, "bigQueryReadClientFactory cannot be null");
    this.requests = requireNonNull(requests, "request cannot be null");
    this.options = options;
    this.bigQueryStorageReadRowsTracer = Optional.empty();
  }

  public Iterator<ReadRowsResponse> readRows() {
    if (requests.isEmpty()) {
      // Partition is empty, probably due to dynamic partition pruning. Cannot return
      // StreamCombiningIterator as it
      // requires at least one request
      return Collections.emptyIterator();
    }
    bigQueryStorageReadRowsTracer.ifPresent(tracer -> tracer.startStream());
    BigQueryReadClient client = bigQueryReadClientFactory.getBigQueryReadClient();
    // With ROUND_ROBIN, no channel affinity is set and the gax channel pool picks the channel. The
    // selector of a cached read client is shared by all reads using that client, and only counts
    // the streams of LEAST_LOADED reads. Slow-stream reconnect works with both modes: LEAST_LOADED
    // guarantees a different channel and puts the slow channel on cooldown, whereas ROUND_ROBIN
    // relies on the channel pool's rotation (~1/N chance of the same channel, no cooldown). Keeping
    // the two options independent avoids implicitly enabling channel affinity when ROUND_ROBIN is
    // selected.
    Optional<ReadRowsChannelSelector> channelSelector =
        options.getReadRowsChannelSelection() == ReadRowsChannelSelection.LEAST_LOADED
            ? Optional.ofNullable(bigQueryReadClientFactory.getReadRowsChannelSelector())
            : Optional.empty();
    Optional<SlowStreamReconnectConfig> slowStreamReconnect =
        options.isReadRowsSlowStreamReconnectEnabled()
            ? Optional.ofNullable(bigQueryReadClientFactory.getReadRowsThroughputStats())
                .map(SlowStreamReconnectConfig::defaults)
            : Optional.empty();

    incomingStream =
        new StreamCombiningIterator(
            client,
            requests,
            options.prebufferResponses,
            options.getMaxReadRowsRetries(),
            channelSelector,
            slowStreamReconnect);
    return incomingStream;
  }

  @Override
  public String toString() {
    return requests.toString();
  }

  @Override
  public void close() {
    if (incomingStream != null) {
      try {
        // There appears to be a race when calling cancel for an already
        // consumed stream can cause an exception to be thrown. Since
        // this is part of the shutdown process, it should be safe to
        // ignore the error.
        incomingStream.cancel();
      } catch (Exception e) {
        logger.debug("Error on cancel call", e);
      }
      incomingStream = null;
    }
  }
}
