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

import java.util.*;

/**
 * Helper class for distributed tracing context propagation.
 * Migrated from Spring Cloud Sleuth to Micrometer Tracing for Spring Boot 3.x compatibility.
 *
 * @author Eko Kurniawan Khannedy
 */
public class SleuthHelper {

  public static final String TRACE_ID_NAME = "traceId";
  public static final String SPAN_ID_NAME = "spanId";
  public static final String PARENT_SPAN_ID_NAME = "parentSpanId";
  public static final String SAMPLED_NAME = "sampled";
  public static final String SPAN_BAGGAGE_HEADER_PREFIX = "baggage-";

  public static Span.Builder createSpanBuilder(Tracer tracer, Map<String, String> map) {
    if (tracer == null || map == null || map.isEmpty()) {
      return null;
    }
    String traceId = map.get(TRACE_ID_NAME);
    String spanId = map.get(SPAN_ID_NAME);
    if (traceId == null || spanId == null) {
      return null;
    }
    return tracer.spanBuilder();
  }

  public static Map<String, String> toMap(Span span) {
    if (span == null) {
      return Collections.emptyMap();
    } else {
      return convertSpanToMap(span);
    }
  }

  private static Map<String, String> convertSpanToMap(Span span) {
    Map<String, String> map = new HashMap<>();

    TraceContext context = span.context();
    if (context != null) {
      map.put(TRACE_ID_NAME, context.traceId());
      map.put(SPAN_ID_NAME, context.spanId());
      if (context.parentId() != null) {
        map.put(PARENT_SPAN_ID_NAME, context.parentId());
      }
      map.put(SAMPLED_NAME, String.valueOf(context.sampled()));
    }

    return map;
  }

  public static String getTraceId(Map<String, String> map) {
    return map != null ? map.get(TRACE_ID_NAME) : null;
  }

  public static String getSpanId(Map<String, String> map) {
    return map != null ? map.get(SPAN_ID_NAME) : null;
  }

  public static String getParentSpanId(Map<String, String> map) {
    return map != null ? map.get(PARENT_SPAN_ID_NAME) : null;
  }

  public static boolean isSampled(Map<String, String> map) {
    if (map == null) {
      return true;
    }
    String sampled = map.get(SAMPLED_NAME);
    return sampled == null || Boolean.parseBoolean(sampled);
  }

}

