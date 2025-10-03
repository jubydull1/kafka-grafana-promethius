package com.example.kafkastarter.messaging;

import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class ProducerService {
    private static final Logger log = LoggerFactory.getLogger(ProducerService.class);
    private final KafkaTemplate<String, MessagePayload> kafkaTemplate;
    @Value("${app.topic}")
    private String topic;

    public ProducerService(KafkaTemplate<String, MessagePayload> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(MessagePayload payload) {
        log.info("Producing -> {}", payload.getMessage());
        kafkaTemplate.send(topic, payload);
    }
}