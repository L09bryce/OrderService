package com.kiru.microservice.order.service;

import com.kiru.microservice.order.event.OrderPlacedEvent;
import com.kiru.microservice.order.model.Order;
import com.kiru.microservice.order.model.OutboxEvent;
import com.kiru.microservice.order.repository.OrderRepository;
import com.kiru.microservice.order.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class OrderPersistenceService {
    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;

    @Transactional
    public void saveOrderAndOutboxEvent(Order order, OrderPlacedEvent event) {
        orderRepository.save(order);
        outboxEventRepository.save(new OutboxEvent(event));
    }
}
