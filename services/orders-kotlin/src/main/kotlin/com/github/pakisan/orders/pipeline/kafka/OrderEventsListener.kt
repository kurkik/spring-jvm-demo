package com.github.pakisan.orders.pipeline.kafka

import com.github.pakisan.orders.pipeline.Destinations
import com.github.pakisan.orders.pipeline.OrderService
import com.github.pakisan.orders.pipeline.dto.OrderEvent
import io.awspring.cloud.sqs.operations.SqsTemplate
import org.springframework.beans.factory.annotation.Value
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
    private val sqsTemplate: SqsTemplate,
    @Value("\${demo.sqs.fulfilment-queue}") private val fulfilmentQueue: String,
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
     * Cross-protocol forward: Apache Kafka to Amazon SQS.
     */
    @KafkaListener(
        topics = [Destinations.KAFKA_ORDERS_PAID],
        groupId = "orders-pipeline",
        containerFactory = "orderListenerContainerFactory",
        properties = [ORDER_EVENT],
    )
    fun onOrderPaid(order: OrderEvent) {
        sqsTemplate.send<OrderEvent> { to -> to.queue(fulfilmentQueue).payload(order) }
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
