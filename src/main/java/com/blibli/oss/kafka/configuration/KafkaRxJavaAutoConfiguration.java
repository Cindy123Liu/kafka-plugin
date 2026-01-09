package com.blibli.oss.kafka.configuration;

import com.blibli.oss.kafka.producer.KafkaProducer;
import com.blibli.oss.kafka.producer.PlainKafkaProducer;
import com.blibli.oss.kafka.producer.impl.KafkaProducerImpl;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Single;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@ConditionalOnClass({Single.class, Observable.class})
@Configuration
@AutoConfigureAfter({KafkaAutoConfiguration.class})
public class KafkaRxJavaAutoConfiguration {

  @Bean
  public KafkaProducer kafkaProducer(@Autowired PlainKafkaProducer plainKafkaProducer) {
    return new KafkaProducerImpl(plainKafkaProducer);
  }

}
