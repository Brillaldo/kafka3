package com.products.kafkaservice.service;

import com.products.kafkaservice.model.ProductRetryJob;
import com.products.kafkaservice.repository.ProductRepository;
import com.products.kafkaservice.service.handler.BaseRetryHandler;
import com.products.kafkaservice.service.handler.RetryHandler;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import java.time.LocalDateTime;
import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProductService {
    private final ProductRepository repository;
    private final RestTemplate restTemplate;
    private final MailService mailService;
    private RetryHandler<ProductRetryJob> chain;

    @PostConstruct
    public void init() {
        this.chain = new StepAProduct(restTemplate);
        RetryHandler<ProductRetryJob> stepB = new StepBNotification(mailService);
        RetryHandler<ProductRetryJob> stepC = new StepCUpdateStatus();

        this.chain.setNext(stepB);
        stepB.setNext(stepC);
    }

    public void processPending() {
        List<ProductRetryJob> pending = repository.findByStatusAndNextRunBefore("PENDING", LocalDateTime.now());
        for (ProductRetryJob job : pending) {
            try {
                chain.handle(job);
            } catch (Exception e) {
                log.error("Error processing Product Job {}: {}", job.getId(), e.getMessage());
                job.setLastError(e.getMessage());
                job.setRetryCount(job.getRetryCount() + 1);
                job.setNextRun(LocalDateTime.now().plusSeconds(30));
                mailService.sendFailureEmail("admin@example.com", "Producto Fallido", e.getMessage());
                if (job.getRetryCount() > 3) job.setStatus("FAILED");
            } finally {
                repository.save(job);
            }
        }
    }

    @RequiredArgsConstructor
    private static class StepAProduct extends BaseRetryHandler<ProductRetryJob> {
        private final RestTemplate restTemplate;
        @Override
        public void handle(ProductRetryJob job) {
            if (!"SUCCESS".equals(job.getStepAStatus())) {
                try {
                    restTemplate.postForEntity("http://api-gateway:8080/post", job.getData(), String.class);
                    job.setStepAStatus("SUCCESS");
                } catch (Exception e) {
                    throw new RuntimeException("Error en Paso A (POST): " + e.getMessage());
                }
            }
            next(job);
        }
    }

    @RequiredArgsConstructor
    private static class StepBNotification extends BaseRetryHandler<ProductRetryJob> {
        private final MailService mailService;
        @Override
        public void handle(ProductRetryJob job) {
            if (!"SUCCESS".equals(job.getStepBStatus())) {
                mailService.sendSuccessEmail("admin@example.com", "Producto Creado", "El producto se creó correctamente.");
                job.setStepBStatus("SUCCESS");
            }
            next(job);
        }
    }

    private static class StepCUpdateStatus extends BaseRetryHandler<ProductRetryJob> {
        @Override
        public void handle(ProductRetryJob job) {
            job.setStepCStatus("SUCCESS");
            job.setStatus("SUCCESS");
        }
    }
}
