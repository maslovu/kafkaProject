package com.maslov.exception;

/**
 * Нас прервали (shutdown / cancel / таймаут выше). Тег: send.interrupted.
 */
public class BulkheadInterruptedException extends RuntimeException {
    public BulkheadInterruptedException(String msg, Throwable cause) {
        super(msg, cause);
    }
}
