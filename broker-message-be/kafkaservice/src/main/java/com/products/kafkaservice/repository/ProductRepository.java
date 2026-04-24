package com.products.kafkaservice.repository;

import com.products.kafkaservice.model.ProductRetryJob;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface ProductRepository extends JpaRepository<ProductRetryJob, Long> {
    List<ProductRetryJob> findByStatusAndNextRunBefore(String status, LocalDateTime time);
}
