/*
 * Copyright 2018 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.blibli.oss.kafka.sleuth;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Test for SleuthHelper with Micrometer Tracing.
 * Migrated from Spring Cloud Sleuth to Micrometer Tracing for Spring Boot 3.x compatibility.
 *
 * @author Eko Kurniawan Khannedy
 */
@ExtendWith(MockitoExtension.class)
public class SleuthHelperTest {

  @Mock
  private Tracer tracer;

  @Mock
  private Span span;

  @Mock
  private TraceContext traceContext;

  @Mock
  private Span.Builder spanBuilder;

  @Test
  public void testCreateSpanBuilderWithNullTracer() {
    assertNull(SleuthHelper.createSpanBuilder(null, null));
    assertNull(SleuthHelper.createSpanBuilder(null, Collections.emptyMap()));
  }

  @Test
  public void testCreateSpanBuilderWithNullMap() {
    assertNull(SleuthHelper.createSpanBuilder(tracer, null));
    assertNull(SleuthHelper.createSpanBuilder(tracer, Collections.emptyMap()));
  }

  @Test
  public void testCreateSpanBuilderWithMissingIds() {
    Map<String, String> map = new HashMap<>();
    map.put(SleuthHelper.TRACE_ID_NAME, "traceId123");
    assertNull(SleuthHelper.createSpanBuilder(tracer, map));

    map.clear();
    map.put(SleuthHelper.SPAN_ID_NAME, "spanId123");
    assertNull(SleuthHelper.createSpanBuilder(tracer, map));
  }

  @Test
  public void testCreateSpanBuilderWithValidData() {
    Map<String, String> map = new HashMap<>();
    map.put(SleuthHelper.TRACE_ID_NAME, "traceId123");
    map.put(SleuthHelper.SPAN_ID_NAME, "spanId123");

    when(tracer.spanBuilder()).thenReturn(spanBuilder);

    Span.Builder result = SleuthHelper.createSpanBuilder(tracer, map);

    assertNotNull(result);
    verify(tracer).spanBuilder();
  }

  @Test
  public void testNullSpan() {
    assertEquals(Collections.emptyMap(), SleuthHelper.toMap(null));
  }

  @Test
  public void testToMapWithValidSpan() {
    when(span.context()).thenReturn(traceContext);
    when(traceContext.traceId()).thenReturn("traceId123");
    when(traceContext.spanId()).thenReturn("spanId456");
    when(traceContext.parentId()).thenReturn("parentId789");
    when(traceContext.sampled()).thenReturn(true);

    Map<String, String> map = SleuthHelper.toMap(span);

    assertEquals("traceId123", map.get(SleuthHelper.TRACE_ID_NAME));
    assertEquals("spanId456", map.get(SleuthHelper.SPAN_ID_NAME));
    assertEquals("parentId789", map.get(SleuthHelper.PARENT_SPAN_ID_NAME));
    assertEquals("true", map.get(SleuthHelper.SAMPLED_NAME));
  }

  @Test
  public void testToMapWithNullParentId() {
    when(span.context()).thenReturn(traceContext);
    when(traceContext.traceId()).thenReturn("traceId123");
    when(traceContext.spanId()).thenReturn("spanId456");
    when(traceContext.parentId()).thenReturn(null);
    when(traceContext.sampled()).thenReturn(false);

    Map<String, String> map = SleuthHelper.toMap(span);

    assertEquals("traceId123", map.get(SleuthHelper.TRACE_ID_NAME));
    assertEquals("spanId456", map.get(SleuthHelper.SPAN_ID_NAME));
    assertNull(map.get(SleuthHelper.PARENT_SPAN_ID_NAME));
    assertEquals("false", map.get(SleuthHelper.SAMPLED_NAME));
  }

  @Test
  public void testGetTraceId() {
    Map<String, String> map = new HashMap<>();
    map.put(SleuthHelper.TRACE_ID_NAME, "traceId123");

    assertEquals("traceId123", SleuthHelper.getTraceId(map));
    assertNull(SleuthHelper.getTraceId(null));
  }

  @Test
  public void testGetSpanId() {
    Map<String, String> map = new HashMap<>();
    map.put(SleuthHelper.SPAN_ID_NAME, "spanId456");

    assertEquals("spanId456", SleuthHelper.getSpanId(map));
    assertNull(SleuthHelper.getSpanId(null));
  }

  @Test
  public void testGetParentSpanId() {
    Map<String, String> map = new HashMap<>();
    map.put(SleuthHelper.PARENT_SPAN_ID_NAME, "parentId789");

    assertEquals("parentId789", SleuthHelper.getParentSpanId(map));
    assertNull(SleuthHelper.getParentSpanId(null));
  }

  @Test
  public void testIsSampled() {
    Map<String, String> map = new HashMap<>();
    map.put(SleuthHelper.SAMPLED_NAME, "true");
    assertTrue(SleuthHelper.isSampled(map));

    map.put(SleuthHelper.SAMPLED_NAME, "false");
    assertFalse(SleuthHelper.isSampled(map));

    map.clear();
    assertTrue(SleuthHelper.isSampled(map));

    assertTrue(SleuthHelper.isSampled(null));
  }

}
