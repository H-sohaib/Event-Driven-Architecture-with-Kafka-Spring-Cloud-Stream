package com.ap1.event_driven_architecture_kafka.consumers;

import java.time.Duration;
import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import com.ap1.event_driven_architecture_kafka.dto.PageEvent;

// import lombok.extern.slf4j.Slf4j;

@Component
// @Slf4j
public class kafkaHundlers {

  @Bean
  public Consumer<PageEvent> getEvent() {
    return (event) -> {
      System.out.println("*****************************");
      System.out.println(event);
      System.out.println("*****************************");
    };
  }

  @Bean
  public Supplier<PageEvent> pageEventSupplier() {
    return () -> {
      return new PageEvent(
          1 + (new Random().nextLong(10000)),
          Math.random() > 0.5 ? "P1" : "P2",
          new Date(),
          10 + new Random().nextLong(10000));
    };
  }

  @Bean
  public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
    return (input) -> input
        // .filter((k, v) -> v.duration() > 100)
        .map((k, v) -> new KeyValue<>(v.username(), v.duration()))
        .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
        .count(Materialized.as("count-store"))
        .toStream()
        .peek((k, v) -> {
          System.out.println("=======>  " + k.key());
          System.out.println("=======>  " + v);
        })
        .map((k, v) -> new KeyValue<>(k.key(), v));
  }
}
