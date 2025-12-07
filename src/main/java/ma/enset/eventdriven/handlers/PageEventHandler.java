package ma.enset.eventdriven.handlers;

import lombok.extern.slf4j.Slf4j;
import ma.enset.eventdriven.events.PageEvent;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

@Slf4j
@Component
public class PageEventHandler {

    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return pageEvent -> log.info("PageEvent : {}", pageEvent);
    }

    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return () -> {
            String page = Math.random() > 0.5 ? "P1" : "P2";
            String user = Math.random() > 0.5 ? "U1" : "U2";
            return new PageEvent(page, user, new Date(), new Random().nextInt(10000));
        };
    }

    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
        log.info("kStreamFunction");
        return input -> input
                .filter((k, v) -> v.duration() > 100)
                .map((k, v) -> new KeyValue<>(v.name(), v.duration()))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                .windowedBy(TimeWindows.of(Duration.ofSeconds(5)))
                .count(Materialized.as("count-store"))
                .toStream()
                .map((k, v) -> new KeyValue<>(k.key(), v));
    }
}
