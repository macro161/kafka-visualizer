package dev.kafkavisualizer.spring;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;

/** Order does not matter here, so a failed record must not hold up the others. */
@Component
public class EmailListener {

    // snippet:start spring-retry-topic
    // Failed records move to orders-retry-1000, -2000 and -4000,
    // then to orders-dlt. The main topic keeps flowing, out of order.
    @RetryableTopic(
        attempts = "4",
        backOff = @BackOff(delay = 1_000, multiplier = 2),
        exclude = InvalidOrderException.class)
    @KafkaListener(id = "emails", topics = "orders")
    void sendEmail(ConsumerRecord<String, String> record) {
        System.out.println("Emailing about " + record.key());
    }

    @DltHandler
    void gaveUp(ConsumerRecord<String, String> record) {
        System.err.println("No email for " + record.key());
    }
    // snippet:end
}
