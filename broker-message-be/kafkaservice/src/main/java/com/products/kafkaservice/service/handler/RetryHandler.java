package com.products.kafkaservice.service.handler;

public interface RetryHandler<T> {
    void handle(T job);
    void setNext(RetryHandler<T> next);
}
