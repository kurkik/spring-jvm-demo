package com.github.pakisan.notifications.pipeline.kafka

import com.github.pakisan.notifications.pipeline.Destinations
import com.github.pakisan.notifications.pipeline.dto.OrderEvent
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service

@Service
class OrderEventsPublisher(private val orderKafkaTemplate: KafkaTemplate<String, Any>) {

    fun publishAccepted(order: OrderEvent) {
        orderKafkaTemplate.send(Destinations.KAFKA_ORDERS_ACCEPTED, order.orderId, order)
    }
}
