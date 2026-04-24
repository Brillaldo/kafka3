package com.products.kafkaservice.repository;

import com.products.kafkaservice.model.PaymentRetryJob;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface PaymentRepository extends JpaRepository<PaymentRetryJob, Long> {
    List<PaymentRetryJob> findByStatusAndNextRunBefore(String status, LocalDateTime time);
}
