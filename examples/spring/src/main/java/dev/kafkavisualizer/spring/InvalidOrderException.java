package dev.kafkavisualizer.spring;

/** The record itself is wrong, so trying again cannot help. */
public class InvalidOrderException extends RuntimeException {
    public InvalidOrderException(String message) {
        super(message);
    }
}
