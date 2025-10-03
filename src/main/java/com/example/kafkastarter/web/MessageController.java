package com.example.kafkastarter.web;

import com.example.kafkastarter.messaging.*;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/messages")
public class MessageController {
    private final ProducerService producerService;

    public MessageController(ProducerService ps) {
        this.producerService = ps;
    }

    @PostMapping
    public ResponseEntity<String> send(@Valid @RequestBody MessagePayload payload) {
        producerService.send(payload);
        return ResponseEntity.accepted().body("queued");
    }

    @GetMapping("/health")
    public String health() {
        return "ok";
    }
}
