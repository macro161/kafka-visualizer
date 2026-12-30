package dev.kafkavisualizer.spring;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Order matters here, so failures are retried in place by the error handler. */
@Component
public class PaymentListener {

    // snippet:start spring-listener
    @KafkaListener(id = "payments", topics = "orders")
    void onOrder(ConsumerRecord<String, String> record) {
        if (record.value().isBlank()) {
            throw new InvalidOrderException("empty order " + record.key());
        }
        // Do the work here, on this thread. Returning normally means "done",
        // so handing off to @Async would commit work that may still fail.
        charge(record.key(), record.value());
    }
    // snippet:end

    private void charge(String orderId, String order) {
        System.out.println("Charging " + orderId + ": " + order);
    }
}
