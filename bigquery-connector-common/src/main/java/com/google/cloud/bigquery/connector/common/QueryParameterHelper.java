/*
 * Copyright 2025 Google Inc. All Rights Reserved.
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

import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.QueryParameterValue;
import com.google.common.base.Preconditions;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Helper class to store parsed query parameters (Named or Positional) and their mode.
 *
 * <p>Instances of this class are created by the {@link BigQueryUtil} class. This class is immutable
 * and serializable, designed for Java 8 compatibility.
 */
public final class QueryParameterHelper implements Serializable {

  private static final long serialVersionUID = -283738274937293739L; // For Serializable interface

  private final ParameterMode mode;
  private final Map<String, QueryParameterValue> namedParameters;
  private final List<QueryParameterValue> positionalParameters;

  public QueryParameterHelper(
      ParameterMode mode,
      Map<String, QueryParameterValue> named,
      List<QueryParameterValue> positional) {
    this.mode = mode;

    this.namedParameters = Collections.unmodifiableMap(new HashMap<>(named));
    this.positionalParameters = Collections.unmodifiableList(new ArrayList<>(positional));
  }

  static QueryParameterHelper none() {
    return new QueryParameterHelper(
        ParameterMode.NONE, Collections.emptyMap(), Collections.emptyList());
  }

  static QueryParameterHelper named(Map<String, QueryParameterValue> namedParameters) {
    Preconditions.checkNotNull(
        namedParameters, "Input named parameters map cannot be null for named mode");
    return new QueryParameterHelper(ParameterMode.NAMED, namedParameters, Collections.emptyList());
  }

  static QueryParameterHelper positional(List<QueryParameterValue> positionalParameters) {
    Preconditions.checkNotNull(
        positionalParameters,
        "Input positional parameters list cannot be null for positional mode");

    return new QueryParameterHelper(
        ParameterMode.POSITIONAL,
        Collections.emptyMap(), // Pass empty immutable map
        positionalParameters);
  }

  public ParameterMode getMode() {
    return mode;
  }

  /**
   * Returns the named parameters.
   *
   * @return An Optional containing an immutable map of named parameters if mode is NAMED, otherwise
   *     Optional.empty().
   */
  public Optional<Map<String, QueryParameterValue>> getNamedParameters() {
    return mode == ParameterMode.NAMED ? Optional.of(namedParameters) : Optional.empty();
  }

  /**
   * Returns the positional parameters.
   *
   * @return An Optional containing an immutable list of positional parameters if mode is
   *     POSITIONAL, otherwise Optional.empty().
   */
  public Optional<List<QueryParameterValue>> getPositionalParameters() {
    return mode == ParameterMode.POSITIONAL ? Optional.of(positionalParameters) : Optional.empty();
  }

  /** Returns true if no parameters were defined, false otherwise. */
  public boolean isEmpty() {
    return mode == ParameterMode.NONE;
  }

  public QueryJobConfiguration.Builder configureBuilder(QueryJobConfiguration.Builder builder) {
    Preconditions.checkNotNull(builder, "QueryJobConfiguration.Builder cannot be null");

    this.namedParameters.forEach(
        (paramName, paramValue) -> {
          builder.addNamedParameter(paramName, paramValue);
        });
    this.positionalParameters.forEach(
        (paramValue) -> {
          builder.addPositionalParameter(paramValue);
        });

    return builder;
  }

  /**
   * Two helpers are equal if they configure a query with the same parameters, which lets the
   * parameters be part of the key of a materialized query result.
   */
  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof QueryParameterHelper)) {
      return false;
    }
    QueryParameterHelper that = (QueryParameterHelper) o;
    return mode == that.mode
        && namedParameters.equals(that.namedParameters)
        && positionalParameters.equals(that.positionalParameters);
  }

  @Override
  public int hashCode() {
    return Objects.hash(mode, namedParameters, positionalParameters);
  }
}
