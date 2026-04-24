package com.products.kafkaservice.service;

import com.products.kafkaservice.model.PaymentRetryJob;
import com.products.kafkaservice.repository.PaymentRepository;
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
public class PaymentService {
    private final PaymentRepository repository;
    private final RestTemplate restTemplate;
    private final MailService mailService;
    private RetryHandler<PaymentRetryJob> chain;

    @PostConstruct
    public void init() {
        this.chain = new StepAPayment(restTemplate);
        RetryHandler<PaymentRetryJob> stepB = new StepBNotification(mailService);
        RetryHandler<PaymentRetryJob> stepC = new StepCUpdateStatus();

        this.chain.setNext(stepB);
        stepB.setNext(stepC);
    }

    public void processPending() {
        List<PaymentRetryJob> pending = repository.findByStatusAndNextRunBefore("PENDING", LocalDateTime.now());
        for (PaymentRetryJob job : pending) {
            try {
                chain.handle(job);
            } catch (Exception e) {
                log.error("Error processing Payment Job {}: {}", job.getId(), e.getMessage());
                job.setLastError(e.getMessage());
                job.setRetryCount(job.getRetryCount() + 1);
                job.setNextRun(LocalDateTime.now().plusSeconds(30));
                mailService.sendFailureEmail("admin@example.com", "Pago Fallido", e.getMessage());
                if (job.getRetryCount() > 3) job.setStatus("FAILED");
            } finally {
                repository.save(job);
            }
        }
    }

    @RequiredArgsConstructor
    private static class StepAPayment extends BaseRetryHandler<PaymentRetryJob> {
        private final RestTemplate restTemplate;
        @Override
        public void handle(PaymentRetryJob job) {
            if (!"SUCCESS".equals(job.getStepAStatus())) {
                try {
                    // Usamos /post porque es la ruta estándar del simulador httpbin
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
    private static class StepBNotification extends BaseRetryHandler<PaymentRetryJob> {
        private final MailService mailService;
        @Override
        public void handle(PaymentRetryJob job) {
            if (!"SUCCESS".equals(job.getStepBStatus())) {
                mailService.sendSuccessEmail("admin@example.com", "Pago Creado", "El pago se creó correctamente.");
                job.setStepBStatus("SUCCESS");
            }
            next(job);
        }
    }

    private static class StepCUpdateStatus extends BaseRetryHandler<PaymentRetryJob> {
        @Override
        public void handle(PaymentRetryJob job) {
            job.setStepCStatus("SUCCESS");
            job.setStatus("SUCCESS");
        }
    }
}
