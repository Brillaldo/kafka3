package com.products.kafkaservice.kafka;

import com.products.kafkaservice.model.OrderRetryJob;
import com.products.kafkaservice.model.PaymentRetryJob;
import com.products.kafkaservice.model.ProductRetryJob;
import com.products.kafkaservice.repository.OrderRepository;
import com.products.kafkaservice.repository.PaymentRepository;
import com.products.kafkaservice.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import java.time.LocalDateTime;

@Slf4j
@Component
@RequiredArgsConstructor
public class RetryConsumer {

    private final PaymentRepository paymentRepo;
    private final OrderRepository orderRepo;
    private final ProductRepository productRepo;

    @KafkaListener(topics = "payments_retry_jobs")
    public void listenPayments(String message) {
        log.info("Kafka: Recibido reintento de PAGO");
        PaymentRetryJob job = PaymentRetryJob.builder()
                .data(message)
                .status("PENDING")
                .stepAStatus("PENDING")
                .stepBStatus("PENDING")
                .stepCStatus("PENDING")
                .nextRun(LocalDateTime.now())
                .build();
        paymentRepo.save(job);
    }

    @KafkaListener(topics = "order_retry_jobs")
    public void listenOrders(String message) {
        log.info("Kafka: Recibido reintento de ORDEN");
        OrderRetryJob job = OrderRetryJob.builder()
                .data(message)
                .status("PENDING")
                .stepAStatus("PENDING")
                .stepBStatus("PENDING")
                .stepCStatus("PENDING")
                .nextRun(LocalDateTime.now())
                .build();
        orderRepo.save(job);
    }

    @KafkaListener(topics = "product_retry_jobs")
    public void listenProducts(String message) {
        log.info("Kafka: Recibido reintento de PRODUCTO");
        ProductRetryJob job = ProductRetryJob.builder()
                .data(message)
                .status("PENDING")
                .stepAStatus("PENDING")
                .stepBStatus("PENDING")
                .stepCStatus("PENDING")
                .nextRun(LocalDateTime.now())
                .build();
        productRepo.save(job);
    }
}
