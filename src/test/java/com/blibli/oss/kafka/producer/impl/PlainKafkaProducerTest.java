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

package com.blibli.oss.kafka.producer.impl;

import com.blibli.oss.kafka.interceptor.KafkaProducerInterceptor;
import com.blibli.oss.kafka.interceptor.events.ProducerEvent;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Builder;
import lombok.Data;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

/**
 * @author Eko Kurniawan Khannedy
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class PlainKafkaProducerTest {

  public static final String KEY = "key";

  @Mock
  private ObjectMapper objectMapper;

  @Mock
  private ApplicationContext applicationContext;

  @Mock
  private KafkaProducerInterceptor kafkaProducerInterceptor;

  @Mock
  private KafkaTemplate<String, String> kafkaTemplate;

  @Mock
  private SendResult<String, String> sendResult;

  @InjectMocks
  private PlainKafkaProducerImpl kafkaProducer;

  private Request request;

  @BeforeEach
  public void setUp() throws Exception {
    mockObjectMapperSuccessWriteValueAsJson();

    request = Request.builder().id("ID").build();
  }

  private void mockObjectMapperSuccessWriteValueAsJson() throws JsonProcessingException {
    when(objectMapper.writeValueAsString(any()))
        .thenReturn("{}");
  }

  @Test
  public void testSendSuccess() throws Exception {
    mockKafkaTemplateWithSuccessResult();
    kafkaProducer.setApplicationContext(applicationContext);
    kafkaProducer.afterPropertiesSet();

    SendResult<String, String> value = kafkaProducer.send("TOPIC_NAME", request)
        .get();

    assertSame(sendResult, value);
  }

  private void mockKafkaTemplateWithSuccessResult() {
    CompletableFuture<SendResult<String, String>> future = CompletableFuture.completedFuture(sendResult);

    when(kafkaTemplate.send(any(ProducerRecord.class)))
        .thenReturn(future);
  }

  @Test
  public void testSendError() throws Exception {
    mockKafkaTemplateWithExceptionResult();

    assertThrows(Exception.class, () -> kafkaProducer.send("TOPIC_NAME", request).get());
  }

  private void mockKafkaTemplateWithExceptionResult() {
    CompletableFuture<SendResult<String, String>> future = new CompletableFuture<>();
    future.completeExceptionally(new NullPointerException());

    when(kafkaTemplate.send(any(ProducerRecord.class)))
        .thenReturn(future);
  }

  @Test
  public void testSendErrorBecuaseParsingJson() throws Exception {
    mockObjectMapperErrorParsing();

    assertThrows(Exception.class, () -> kafkaProducer.send("TOPIC_NAME", request).get());
  }

  private void mockObjectMapperErrorParsing() throws JsonProcessingException {
    when(objectMapper.writeValueAsString(any()))
        .thenThrow(new JsonParseException(null, "Parsing Error"));
  }

  @Test
  public void testSendSuccessWithInterceptor() throws Exception {
    mockKafkaTemplateWithSuccessResult();
    when(applicationContext.getBeansOfType(KafkaProducerInterceptor.class))
        .thenReturn(Collections.singletonMap(KEY, kafkaProducerInterceptor));

    kafkaProducer.setApplicationContext(applicationContext);
    kafkaProducer.afterPropertiesSet();
    SendResult<String, String> value = kafkaProducer.send("TOPIC_NAME", request)
        .get();

    assertSame(sendResult, value);
    verify(kafkaProducerInterceptor, times(1))
        .beforeSend(any(ProducerEvent.class));
  }

  @Data
  @Builder
  public static class Request {

    private String id;

    private Map<String, String> span;

    private String routingId;
  }

}
