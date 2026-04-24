package com.products.kafkaservice.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.LocalDateTime;

@Entity
@Table(name = "payments_retry_jobs")
@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class PaymentRetryJob {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(columnDefinition = "TEXT")
    private String data;

    private String status; // PENDING, SUCCESS, FAILED
    private int retryCount;
    private LocalDateTime nextRun;
    private String lastError;

    @Column(name = "step_a_status")
    private String stepAStatus; // POST API
    
    @Column(name = "step_b_status")
    private String stepBStatus; // EMAIL
    
    @Column(name = "step_c_status")
    private String stepCStatus; // DB UPDATE
}
