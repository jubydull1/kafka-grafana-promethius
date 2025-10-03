package com.example.kafkastarter.messaging;

import org.slf4j.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ConsumerListener {
    private static final Logger log = LoggerFactory.getLogger(ConsumerListener.class);

    @KafkaListener(topics = "${app.topic}", groupId = "demo-consumer-group")
    public void onMessage(MessagePayload payload) {
        log.info("Consumed <- {}", payload.getMessage());
    }
}