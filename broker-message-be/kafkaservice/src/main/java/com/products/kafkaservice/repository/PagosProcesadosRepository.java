package com.products.kafkaservice.repository;

import com.products.kafkaservice.model.PagosProcesados;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface PagosProcesadosRepository extends MongoRepository<PagosProcesados, String> {
}
