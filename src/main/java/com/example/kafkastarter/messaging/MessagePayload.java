package com.example.kafkastarter.messaging;

import jakarta.validation.constraints.NotBlank;

public class MessagePayload {
    @NotBlank
    private String message;

    public MessagePayload() {
    }

    public MessagePayload(String message) {
        this.message = message;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}