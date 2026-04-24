package com.products.kafkaservice.controller;

import com.products.kafkaservice.dto.ProductDto;
import com.products.kafkaservice.kafka.ProductProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/kafka/productos")
@RequiredArgsConstructor
public class ProductKafkaController {

    private final ProductProducer productProducer;

    @PostMapping("/enviar")
    public ResponseEntity<String> enviarProducto(@RequestBody ProductDto product) {
        productProducer.enviarProducto(product);
        return ResponseEntity.ok("Producto enviado al topic: " + product.getName());
    }
}
