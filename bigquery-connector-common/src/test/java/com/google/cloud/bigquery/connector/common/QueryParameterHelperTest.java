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

import com.google.cloud.bigquery.QueryParameterValue;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.Test;

public class QueryParameterHelperTest {

  @Test
  public void testNamedParametersWithTheSameValuesAreEqual() {
    Map<String, QueryParameterValue> first = new LinkedHashMap<>();
    first.put("tenant", QueryParameterValue.string("a"));
    first.put("limit", QueryParameterValue.int64(10L));
    Map<String, QueryParameterValue> second = new LinkedHashMap<>();
    second.put("limit", QueryParameterValue.int64(10L));
    second.put("tenant", QueryParameterValue.string("a"));

    QueryParameterHelper helper = QueryParameterHelper.named(first);

    assertThat(helper).isEqualTo(QueryParameterHelper.named(second));
    assertThat(helper.hashCode()).isEqualTo(QueryParameterHelper.named(second).hashCode());
  }

  @Test
  public void testNamedParametersWithDifferentValuesAreNotEqual() {
    QueryParameterHelper tenantA =
        QueryParameterHelper.named(ImmutableMap.of("tenant", QueryParameterValue.string("a")));

    assertThat(tenantA)
        .isNotEqualTo(
            QueryParameterHelper.named(ImmutableMap.of("tenant", QueryParameterValue.string("b"))));
    assertThat(tenantA)
        .isNotEqualTo(
            QueryParameterHelper.named(ImmutableMap.of("other", QueryParameterValue.string("a"))));
    assertThat(QueryParameterHelper.named(ImmutableMap.of("value", QueryParameterValue.int64(1L))))
        .isNotEqualTo(
            QueryParameterHelper.named(ImmutableMap.of("value", QueryParameterValue.string("1"))));
  }

  @Test
  public void testPositionalParametersAreComparedInOrder() {
    QueryParameterHelper oneTwo =
        QueryParameterHelper.positional(
            ImmutableList.of(QueryParameterValue.int64(1L), QueryParameterValue.int64(2L)));

    assertThat(oneTwo)
        .isEqualTo(
            QueryParameterHelper.positional(
                ImmutableList.of(QueryParameterValue.int64(1L), QueryParameterValue.int64(2L))));
    assertThat(oneTwo)
        .isNotEqualTo(
            QueryParameterHelper.positional(
                ImmutableList.of(QueryParameterValue.int64(2L), QueryParameterValue.int64(1L))));
  }

  @Test
  public void testModesAreDistinguished() {
    assertThat(QueryParameterHelper.none()).isEqualTo(QueryParameterHelper.none());
    assertThat(QueryParameterHelper.none().hashCode())
        .isEqualTo(QueryParameterHelper.none().hashCode());
    assertThat(QueryParameterHelper.named(ImmutableMap.of()))
        .isNotEqualTo(QueryParameterHelper.none());
    assertThat(QueryParameterHelper.positional(ImmutableList.of()))
        .isNotEqualTo(QueryParameterHelper.named(ImmutableMap.of()));
    assertThat(QueryParameterHelper.none()).isNotEqualTo(null);
    assertThat(QueryParameterHelper.none()).isNotEqualTo("NONE");
  }

  @Test
  public void testEqualAfterSerialization() throws Exception {
    QueryParameterHelper helper =
        QueryParameterHelper.named(ImmutableMap.of("tenant", QueryParameterValue.string("a")));

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(helper);
    }
    Object deserialized;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      deserialized = in.readObject();
    }

    assertThat(deserialized).isEqualTo(helper);
    assertThat(deserialized.hashCode()).isEqualTo(helper.hashCode());
  }
}
