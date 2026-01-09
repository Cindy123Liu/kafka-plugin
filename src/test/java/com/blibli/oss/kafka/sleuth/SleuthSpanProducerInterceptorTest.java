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

import com.blibli.oss.kafka.interceptor.events.ConsumerEvent;
import com.blibli.oss.kafka.interceptor.events.ProducerEvent;
import com.blibli.oss.kafka.properties.KafkaProperties;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import lombok.Builder;
import lombok.Data;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.core.Ordered;

import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

/**
 * Test for SleuthSpanProducerInterceptor with Micrometer Tracing.
 * Migrated from Spring Cloud Sleuth to Micrometer Tracing for Spring Boot 3.x compatibility.
 *
 * @author Eko Kurniawan Khannedy
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class SleuthSpanProducerInterceptorTest {

  public static final String SPAN = "span";

  @Mock
  private KafkaProperties.ModelProperties modelProperties;

  @Mock
  private Tracer tracer;

  @Mock
  private Span mockSpan;

  @Mock
  private TraceContext traceContext;

  private SampleData sampleData = SampleData.builder()
    .build();

  private ProducerEvent producerEvent = ProducerEvent.builder()
    .value(sampleData)
    .build();

  private ConsumerEvent consumerEvent = ConsumerEvent.builder()
    .build();

  private SleuthSpanProducerInterceptor sleuthSpanProducerInterceptor;

  @BeforeEach
  public void setUp() throws Exception {
    sleuthSpanProducerInterceptor = new SleuthSpanProducerInterceptor(modelProperties, tracer);

    when(modelProperties.getTrace()).thenReturn(SPAN);
  }

  @Test
  public void beforeSendWithNoCurrentSpan() {
    when(tracer.currentSpan()).thenReturn(null);
    when(tracer.nextSpan()).thenReturn(mockSpan);
    when(mockSpan.name(anyString())).thenReturn(mockSpan);
    when(mockSpan.start()).thenReturn(mockSpan);
    when(mockSpan.context()).thenReturn(traceContext);
    when(traceContext.traceId()).thenReturn("traceId123");
    when(traceContext.spanId()).thenReturn("spanId456");
    when(traceContext.parentId()).thenReturn(null);
    when(traceContext.sampled()).thenReturn(true);

    sleuthSpanProducerInterceptor.beforeSend(producerEvent);

    verify(tracer).currentSpan();
    verify(tracer).nextSpan();
    verify(mockSpan).name("kafka:producer:" + producerEvent.getTopic());
    verify(mockSpan).start();
  }

  @Test
  public void beforeSendWithExistingSpan() {
    when(tracer.currentSpan()).thenReturn(mockSpan);
    when(mockSpan.context()).thenReturn(traceContext);
    when(traceContext.traceId()).thenReturn("traceId123");
    when(traceContext.spanId()).thenReturn("spanId456");
    when(traceContext.parentId()).thenReturn(null);
    when(traceContext.sampled()).thenReturn(true);

    sleuthSpanProducerInterceptor.beforeSend(producerEvent);

    verify(tracer).currentSpan();
    verify(tracer, never()).nextSpan();
  }

  @Test
  public void testGetOrder() {
    assertEquals(Ordered.HIGHEST_PRECEDENCE, sleuthSpanProducerInterceptor.getOrder());
  }

  @Data
  @Builder
  private static class SampleData {

    private Map<String, String> span = Collections.singletonMap("Test", "Test");
  }
}
