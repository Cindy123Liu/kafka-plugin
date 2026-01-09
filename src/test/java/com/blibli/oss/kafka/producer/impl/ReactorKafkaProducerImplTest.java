package com.blibli.oss.kafka.producer.impl;

import com.blibli.oss.kafka.producer.PlainKafkaProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class ReactorKafkaProducerImplTest {

  public static final String TOPIC = "topic";
  public static final String KEY = "key";
  public static final String MESSAGE = "object";
  public static final Integer PARTITION = 1;
  public static final Long TIMESTAMP = 1L;

  @Mock
  private PlainKafkaProducer plainKafkaProducer;

  @Mock
  private SendResult<String, String> sendResult;

  @InjectMocks
  private ReactorKafkaProducerImpl kafkaProducer;

  @Test
  public void testSend() {
    CompletableFuture<SendResult<String, String>> future = CompletableFuture.completedFuture(sendResult);

    when(plainKafkaProducer.send(TOPIC, KEY, MESSAGE, PARTITION, TIMESTAMP))
      .thenReturn(future);

    SendResult<String, String> result = kafkaProducer.send(TOPIC, KEY, MESSAGE, PARTITION, TIMESTAMP).block();

    assertSame(result, sendResult);
  }
}
