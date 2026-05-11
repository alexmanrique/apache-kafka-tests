package com.example.kafkaproducer.controller;

import com.example.kafkaproducer.service.KafkaProducerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;


import java.util.Map;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final KafkaProducerService producerService;

    public MessageController(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> sendMessage(
            @RequestParam(defaultValue = "messages") String topic,
            @RequestParam(required = false) String key,
            @RequestBody String message) {

        producerService.send(topic, key, message);

        return ResponseEntity.ok(Map.of(
                "status", "sent",
                "topic", topic,
                "message", message
        ));
    }
}
