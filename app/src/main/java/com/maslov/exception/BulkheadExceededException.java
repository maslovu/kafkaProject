package com.maslov.exception;

/**
 * Слишком много одновременных send. Тег: send.permits.exhausted.
 */
public class BulkheadExceededException extends RuntimeException {

    public BulkheadExceededException(String message) {
        super(message);
    }
}
