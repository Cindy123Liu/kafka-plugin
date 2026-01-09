package com.blibli.oss.kafka.producer;

import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

public interface PlainKafkaProducer {

  CompletableFuture<SendResult<String, String>> send(String topic, String key, Object message, Integer partition, Long timestamp);

  default CompletableFuture<SendResult<String, String>> send(String topic, String key, Object message, Integer partition) {
    return send(topic, key, message, null, null);
  }

  default CompletableFuture<SendResult<String, String>> send(String topic, String key, Object message) {
    return send(topic, key, message, null);
  }

  default CompletableFuture<SendResult<String, String>> send(String topic, Object message) {
    return send(topic, null, message);
  }

}
