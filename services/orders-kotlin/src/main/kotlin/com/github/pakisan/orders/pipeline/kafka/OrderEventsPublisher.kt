package com.github.pakisan.orders.pipeline.kafka

import com.github.pakisan.orders.pipeline.Destinations
import com.github.pakisan.orders.pipeline.dto.OrderEvent
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service

@Service
class OrderEventsPublisher(private val orderKafkaTemplate: KafkaTemplate<String, Any>) {

    fun publishAccepted(order: OrderEvent) {
        orderKafkaTemplate.send(Destinations.KAFKA_ORDERS_ACCEPTED, order.orderId, order)
    }
}
