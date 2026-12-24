package com.github.pakisan.orders.pipeline.kafka

import com.github.pakisan.orders.pipeline.Destinations
import com.github.pakisan.orders.pipeline.OrderService
import com.github.pakisan.orders.pipeline.dto.OrderEvent
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.stereotype.Component

/**
 * The type of a record that carries no `__TypeId__` header.
 */
private const val ORDER_EVENT = "spring.json.value.default.type=com.github.pakisan.orders.pipeline.dto.OrderEvent"

@Component
class OrderEventsListener(
    private val orderService: OrderService,
) {

    /**
     * Call-chain forward: listener, [OrderService], [OrderEventsPublisher].
     */
    @KafkaListener(
        topics = ["\${demo.kafka.orders-created-topic}"],
        groupId = "orders-pipeline",
        containerFactory = "orderListenerContainerFactory",
        properties = [ORDER_EVENT],
    )
    fun onOrderCreated(order: OrderEvent) {
        orderService.accept(order)
    }

    /**
     * Reply.
     */
    @KafkaListener(
        topics = [Destinations.KAFKA_ORDERS_VALIDATE],
        groupId = "orders-pipeline",
        containerFactory = "orderListenerContainerFactory",
        properties = [ORDER_EVENT],
    )
    @SendTo(Destinations.KAFKA_ORDERS_VALIDATED)
    fun validate(order: OrderEvent): OrderEvent = order.copy(customer = order.customer.trim())
}
