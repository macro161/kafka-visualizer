package dev.kafkavisualizer.spring;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/** Retries that keep the order of a partition. */
@Configuration
public class KafkaErrorConfig {

    // snippet:start spring-errors
    /** Spring Boot hands this bean to every @KafkaListener container. */
    @Bean
    CommonErrorHandler errorHandler(KafkaOperations<?, ?> kafka) {
        // Try again after 1, 2 and 4 seconds. The partition waits meanwhile.
        var backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000);
        backOff.setMultiplier(2);

        // Then publish to "<topic>-dlt" and move on.
        var handler = new DefaultErrorHandler(
            new DeadLetterPublishingRecoverer(kafka), backOff);

        // Straight to the dead letters: a retry cannot fix these.
        handler.addNotRetryableExceptions(InvalidOrderException.class);
        return handler;
    }
    // snippet:end
}
