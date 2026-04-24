package com.products.kafkaservice.scheduler;

import com.products.kafkaservice.service.OrderService;
import com.products.kafkaservice.service.PaymentService;
import com.products.kafkaservice.service.ProductService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class RetryScheduler {

    private final PaymentService paymentService;
    private final OrderService orderService;
    private final ProductService productService;

    @Scheduled(fixedRate = 10000)
    public void runPaymentRetries() {
        paymentService.processPending();
    }

    @Scheduled(fixedRate = 10000)
    public void runOrderRetries() {
        orderService.processPending();
    }

    @Scheduled(fixedRate = 10000)
    public void runProductRetries() {
        productService.processPending();
    }
}
