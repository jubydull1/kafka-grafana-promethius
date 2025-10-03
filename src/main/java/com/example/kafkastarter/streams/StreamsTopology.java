package com.example.kafkastarter.streams;

import com.example.kafkastarter.messaging.MessagePayload;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.*;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;

@Configuration
@EnableKafkaStreams
public class StreamsTopology {
    @Bean
    public KStream<String, MessagePayload> kstream(StreamsBuilder builder) {
        var jsonSerde = new JsonSerde<>(MessagePayload.class);
        KStream<String, MessagePayload> input = builder.stream("demo-topic", Consumed.with(Serdes.String(), jsonSerde));
        KStream<String, MessagePayload> processed = input.filter((k, v) -> v != null && v.getMessage() != null && !v.getMessage().isBlank()).mapValues(v -> new MessagePayload(v.getMessage().toUpperCase()));
        processed.to("demo-topic-processed", Produced.with(Serdes.String(), jsonSerde));
        KTable<Windowed<String>, Long> counts = input.filter((k, v) -> v != null && v.getMessage() != null && !v.getMessage().isBlank()).map((k, v) -> KeyValue.pair("all", v)).groupByKey(Grouped.with(Serdes.String(), jsonSerde)).windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1))).count();
        counts.toStream().map((wkey, count) -> KeyValue.pair(wkey.key(), wkey.window().startTime() + " -> " + count)).to("demo-topic-counts", Produced.with(Serdes.String(), Serdes.String()));
        return processed;
    }
}