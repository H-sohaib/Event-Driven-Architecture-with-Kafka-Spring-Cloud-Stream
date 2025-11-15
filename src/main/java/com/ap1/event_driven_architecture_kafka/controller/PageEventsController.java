package com.ap1.event_driven_architecture_kafka.controller;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;

import com.ap1.event_driven_architecture_kafka.dto.PageEvent;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;

@RestController()
@RequestMapping("/publish-event")
@RequiredArgsConstructor
public class PageEventsController {

  private final StreamBridge streamBridge;
  private final InteractiveQueryService interactiveQueryService;

  @GetMapping
  public String publishPageEvent(@RequestParam("name") String eventName, @RequestParam("topic") String topic) {

    PageEvent pageEvent = new PageEvent(1 + (new Random().nextLong(10000)), eventName,
        new Date(System.currentTimeMillis()),
        10 + new Random().nextLong(9000));

    try {
      streamBridge.send(topic, pageEvent);
      return "Event published successfully to topic: " + topic;
    } catch (Exception e) {
      throw e;
    }

  }

  @GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  public Flux<Map<String, Long>> analytics() {
    return Flux.interval(Duration.ofSeconds(1))
        .map(sequence -> {
          Map<String, Long> stringLongMap = new HashMap<>();
          ReadOnlyWindowStore<String, Long> windowStore = interactiveQueryService.getQueryableStore("count-store",
              QueryableStoreTypes.windowStore());
          Instant now = Instant.now();
          Instant from = now.minusMillis(5000);
          KeyValueIterator<Windowed<String>, Long> fetchAll = windowStore.fetchAll(from, now);
          // WindowStoreIterator<Long> fetchAll = windowStore.fetch(page, from, now);
          while (fetchAll.hasNext()) {
            KeyValue<Windowed<String>, Long> next = fetchAll.next();
            stringLongMap.put(next.key.key(), next.value);
          }
          return stringLongMap;
        });
  }

}
