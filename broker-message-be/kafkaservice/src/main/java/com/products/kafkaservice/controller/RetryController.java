package com.products.kafkaservice.controller;

import com.products.kafkaservice.dto.RetryJobPayload;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/kafka/retry")
@RequiredArgsConstructor
public class RetryController {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topic.payments.retry}")
    private String paymentsTopic;

    @PostMapping("/enviar")
    public ResponseEntity<String> enviarAReintento(@RequestBody RetryJobPayload payload) {
        // Enviamos al topic de pagos por defecto para la prueba
        kafkaTemplate.send(paymentsTopic, payload.getJobType(), payload);
        return ResponseEntity.ok("Payload de reintento enviado al topic: " + paymentsTopic);
    }
}
