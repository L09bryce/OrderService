package com.kiru.microservice.order.model;

import com.kiru.microservice.order.event.OrderPlacedEvent;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class OutboxEventTest {

    @Test
    void preservesEventIdWhenRebuildingEventForRetry() {
        OrderPlacedEvent event = new OrderPlacedEvent();
        event.setOrderNumber("order-123");
        event.setEventId("event-456");
        event.setEmail("customer@example.com");
        event.setFirstName("Ada");
        event.setLastName("Lovelace");

        OutboxEvent outboxEvent = new OutboxEvent(event);
        OrderPlacedEvent retryEvent = outboxEvent.toOrderPlacedEvent();

        assertEquals("event-456", retryEvent.getEventId().toString());
    }
}
