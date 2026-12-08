package com.kiru.microservice.order.service;

import com.kiru.microservice.order.client.InventoryClient;
import com.kiru.microservice.order.dto.OrderRequest;
import com.kiru.microservice.order.event.OrderPlacedEvent;
import com.kiru.microservice.order.model.Order;
import com.kiru.microservice.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

import static com.kiru.microservice.order.client.InventoryClient.log;

@Service
@RequiredArgsConstructor
public class OrderService {
    private final OrderRepository orderRepository;
    private final InventoryClient inventoryClient;
    private final OrderPersistenceService orderPersistenceService;

    public void placeOrder(OrderRequest orderRequest) {
        // Validate OrderRequest
        if (orderRequest == null || orderRequest.skuCode() == null || orderRequest.quantity() == null
                || orderRequest.userDetails() == null
                || orderRequest.userDetails().email() == null
                || orderRequest.userDetails().email().isBlank()) {
            throw new IllegalArgumentException("Invalid OrderRequest: SKU Code, Quantity, and User Email must not be null or blank.");
        }

        // Check product availability
        var isProductInStock = inventoryClient.isInStock(orderRequest.skuCode(), orderRequest.quantity());


        if (isProductInStock) {
            // Create the order and event
            Order order = new Order();
            order.setOrderNumber(UUID.randomUUID().toString());
            order.setUserEmail(orderRequest.userDetails().email());
            order.setPrice(orderRequest.price());
            order.setSkuCode(orderRequest.skuCode());
            order.setQuantity(orderRequest.quantity());

            OrderPlacedEvent orderPlacedEvent = new OrderPlacedEvent();
            orderPlacedEvent.setOrderNumber(order.getOrderNumber());
            orderPlacedEvent.setEmail(orderRequest.userDetails().email());
            orderPlacedEvent.setFirstName(orderRequest.userDetails().firstName());
            orderPlacedEvent.setLastName(orderRequest.userDetails().lastName());
            orderPlacedEvent.setEventId(UUID.randomUUID().toString());
            orderPersistenceService.saveOrderAndOutboxEvent(order, orderPlacedEvent);
        } else {
            throw new RuntimeException("Product with SKU Code " + orderRequest.skuCode() + " is not in stock.");
        }
    }

    public List<Order> findOrdersByUserEmail(String userEmail) {
        if (userEmail == null || userEmail.isBlank()) {
            throw new IllegalArgumentException("User email must not be null or blank.");
        }
        return orderRepository.findByUserEmail(userEmail);
    }
}