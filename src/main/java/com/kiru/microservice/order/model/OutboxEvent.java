package com.kiru.microservice.order.model;

import com.kiru.microservice.order.event.OrderPlacedEvent;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

@Entity
@Table(name = "t_outbox_events")
@Getter
@Setter
@NoArgsConstructor
public class OutboxEvent {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "order_number", nullable = false, unique = true)
    private String orderNumber;

    @Column(name = "event_id", nullable = false, unique = true)
    private String eventId;

    @Column(nullable = false)
    private String email;

    @Column(name = "first_name")
    private String firstName;

    @Column(name = "last_name")
    private String lastName;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "published_at")
    private Instant publishedAt;

    public OutboxEvent(OrderPlacedEvent event) {
        this.orderNumber = event.getOrderNumber().toString();
        this.eventId = event.getEventId().toString();
        this.email = event.getEmail().toString();
        this.firstName = event.getFirstName() == null ? null : event.getFirstName().toString();
        this.lastName = event.getLastName() == null ? null : event.getLastName().toString();
        this.createdAt = Instant.now();
    }

    public OrderPlacedEvent toOrderPlacedEvent() {
        OrderPlacedEvent event = new OrderPlacedEvent();
        event.setOrderNumber(orderNumber);
        event.setEmail(email);
        event.setFirstName(firstName);
        event.setLastName(lastName);
        event.setEventId(eventId);
        return event;
    }
}
