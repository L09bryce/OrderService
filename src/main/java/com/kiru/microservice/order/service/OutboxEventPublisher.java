package com.kiru.microservice.order.service;

import com.kiru.microservice.order.event.OrderPlacedEvent;
import com.kiru.microservice.order.model.OutboxEvent;
import com.kiru.microservice.order.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.kiru.microservice.order.client.InventoryClient.log;

@Component
@RequiredArgsConstructor
public class OutboxEventPublisher {
    private static final String TOPIC = "order-placed-topic";
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, OrderPlacedEvent> kafkaTemplate;

    @Scheduled(fixedDelayString = "${app.kafka.outbox.poll-interval-ms:1000}")
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents = outboxEventRepository.findTop100ByPublishedAtIsNullOrderByIdAsc();
        for (OutboxEvent outboxEvent : pendingEvents) {
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
            publish(outboxEvent);
        }
    }

    private void publish(OutboxEvent outboxEvent) {
        OrderPlacedEvent event = outboxEvent.toOrderPlacedEvent();
        try {
            var result = kafkaTemplate.send(TOPIC, outboxEvent.getOrderNumber(), event)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            outboxEvent.setPublishedAt(Instant.now());
            outboxEventRepository.save(outboxEvent);
            log.info("Published outbox event {} to Kafka topic {}, partition {}, offset {}",
                    outboxEvent.getId(), TOPIC,
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while publishing outbox event {}", outboxEvent.getId(), exception);
        } catch (ExecutionException | TimeoutException | KafkaException exception) {
            log.error("Failed to publish outbox event {}; it will be retried",
                    outboxEvent.getId(), exception);
        }
    }
}
