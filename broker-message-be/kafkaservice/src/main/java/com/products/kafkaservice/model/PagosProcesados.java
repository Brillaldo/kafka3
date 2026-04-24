package com.products.kafkaservice.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import java.time.LocalDateTime;

@Document(collection = "pagos_procesados")
@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class PagosProcesados {
    @Id
    private String id;
    private Long retryJobId;
    private String payload;
    private LocalDateTime processedAt;
}
