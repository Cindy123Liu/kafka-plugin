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

import com.blibli.oss.kafka.interceptor.KafkaConsumerInterceptor;
import com.blibli.oss.kafka.interceptor.events.ConsumerEvent;
import com.blibli.oss.kafka.properties.KafkaProperties;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.Ordered;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;

/**
 * Consumer interceptor for distributed tracing context propagation.
 * Migrated from Spring Cloud Sleuth to Micrometer Tracing for Spring Boot 3.x compatibility.
 *
 * @author Eko Kurniawan Khannedy
 */
@Slf4j
public class SleuthSpanConsumerInterceptor implements KafkaConsumerInterceptor {

  private static final String KAFKA_COMPONENT = "kafka:consumer";

  private KafkaProperties.ModelProperties modelProperties;

  private ObjectMapper objectMapper;

  private Tracer tracer;

  public SleuthSpanConsumerInterceptor(KafkaProperties.ModelProperties modelProperties, ObjectMapper objectMapper,
                                       Tracer tracer) {
    this.modelProperties = modelProperties;
    this.objectMapper = objectMapper;
    this.tracer = tracer;
  }

  @Override
  public boolean beforeConsume(ConsumerEvent event) {
    try {
      Map<String, String> spanData = getSpan(event.getValue());
      if (spanData != null && !spanData.isEmpty()) {
        String traceId = SleuthHelper.getTraceId(spanData);
        String spanId = SleuthHelper.getSpanId(spanData);
        if (traceId != null && spanId != null) {
          log.debug("Continue trace span with traceId={}, spanId={}", traceId, spanId);
        }
      } else {
        String name = KAFKA_COMPONENT + ":" + event.getTopic();
        Span currentSpan = tracer.currentSpan();
        if (currentSpan != null) {
          currentSpan.end();
        }
        Span newSpan = tracer.nextSpan().name(name).start();
        log.debug("Tracing span is not available, create new one");
      }
    } catch (Throwable throwable) {
      log.error("Failed continue span", throwable);
    }

    return false;
  }

  private Map<String, String> getSpan(String json) throws IOException {
    return Optional.ofNullable(objectMapper.readTree(json))
      .map(value -> value.get(modelProperties.getTrace()))
      .map(value -> objectMapper.treeAsTokens(value))
      .map(this::getMap)
      .orElse(Collections.emptyMap());
  }

  private Map<String, String> getMap(JsonParser value) {
    try {
      return objectMapper.readValue(value, new TypeReference<Map<String, String>>() {
      });
    } catch (IOException e) {
      log.error("Failed get map from span attribute", e);
      return Collections.emptyMap();
    }
  }

  @Override
  public int getOrder() {
    return Ordered.HIGHEST_PRECEDENCE;
  }

}
