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

import com.google.cloud.bigquery.storage.v1.CreateReadSessionRequest;
import java.util.Objects;
import java.util.Optional;

/**
 * Identifies a read session in the read session cache of {@link ReadSessionCreator}: the caller,
 * the BigQuery Storage endpoint and the request that created the session.
 */
final class ReadSessionCacheKey {

  private final BigQueryCallerIdentity callerIdentity;
  private final Optional<String> bigQueryStorageGrpcEndpoint;
  private final CreateReadSessionRequest request;

  ReadSessionCacheKey(
      BigQueryCallerIdentity callerIdentity,
      Optional<String> bigQueryStorageGrpcEndpoint,
      CreateReadSessionRequest request) {
    this.callerIdentity = checkNotNull(callerIdentity, "callerIdentity");
    this.bigQueryStorageGrpcEndpoint =
        checkNotNull(bigQueryStorageGrpcEndpoint, "bigQueryStorageGrpcEndpoint");
    this.request = checkNotNull(request, "request");
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ReadSessionCacheKey)) {
      return false;
    }
    ReadSessionCacheKey that = (ReadSessionCacheKey) o;
    return callerIdentity.equals(that.callerIdentity)
        && bigQueryStorageGrpcEndpoint.equals(that.bigQueryStorageGrpcEndpoint)
        && request.equals(that.request);
  }

  @Override
  public int hashCode() {
    return Objects.hash(callerIdentity, bigQueryStorageGrpcEndpoint, request);
  }
}
