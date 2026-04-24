package com.products.kafkaservice.repository;

import com.products.kafkaservice.model.OrderRetryJob;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface OrderRepository extends JpaRepository<OrderRetryJob, Long> {
    List<OrderRetryJob> findByStatusAndNextRunBefore(String status, LocalDateTime time);
}
