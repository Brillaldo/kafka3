package com.products.kafkaservice.service.handler;

public abstract class BaseRetryHandler<T> implements RetryHandler<T> {
    protected RetryHandler<T> next;

    @Override
    public void setNext(RetryHandler<T> next) {
        this.next = next;
    }

    protected void next(T job) {
        if (next != null) {
            next.handle(job);
        }
    }
}
