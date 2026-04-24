package com.products.kafkaservice.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class RetryJobPayload {
    private Object data;
    private boolean sendEmail;
    private boolean updateRetryJobs;
    private Map<String, String> status; // stepA, stepB, stepC
    private int retryCount;
    private int maxRetries;
    private String jobType; // PAYMENTS, ORDERS, PRODUCTS
    private String error;
}
