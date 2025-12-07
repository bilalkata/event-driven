package ma.enset.eventdriven.controllers;


import lombok.AllArgsConstructor;
import ma.enset.eventdriven.events.PageEvent;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

@RestController
@AllArgsConstructor
@RequestMapping("/events")
public class PageEventController {

    private final StreamBridge streamBridge;
    private final InteractiveQueryService interactiveQueryService;

    @GetMapping("/publish")
    public PageEvent publish(String name, String topic) {
        String user = Math.random() > 0.5 ? "U1" : "U2";
        long duration = (long) 10 + new Random().nextInt(10000);
        PageEvent pageEvent = new PageEvent(name, user, new Date(), duration);
        streamBridge.send(topic, pageEvent);
        return pageEvent;
    }

    @GetMapping(value = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Map<String, Long>> analytics() {
        return Flux.interval(Duration.ofSeconds(1))
                .map(s -> {
                    Map<String, Long> values = new HashMap<>();
                    ReadOnlyWindowStore<String, Long> windowStore = interactiveQueryService.getQueryableStore("count-store", QueryableStoreTypes.windowStore());
                    Instant now = Instant.now();
                    Instant start = now.minusMillis(5000);
                    KeyValueIterator<Windowed<String>, Long> stores = windowStore.fetchAll(start, now);
                    while (stores.hasNext()) {
                        KeyValue<Windowed<String>, Long> next = stores.next();
                        values.put(next.key.key(), next.value);
                    }
                    return values;
                });
    }
}
