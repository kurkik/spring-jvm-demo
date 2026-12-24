package com.github.pakisan.orders.pipeline

import com.github.pakisan.orders.pipeline.dto.OrderEvent
import com.github.pakisan.orders.pipeline.kafka.OrderEventsPublisher
import org.springframework.stereotype.Service

@Service
class OrderService(private val publisher: OrderEventsPublisher) {

    fun accept(order: OrderEvent) {
        publisher.publishAccepted(order)
    }
}
