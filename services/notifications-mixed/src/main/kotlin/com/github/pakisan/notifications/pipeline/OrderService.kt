package com.github.pakisan.notifications.pipeline

import com.github.pakisan.notifications.pipeline.dto.OrderEvent
import com.github.pakisan.notifications.pipeline.kafka.OrderEventsPublisher
import org.springframework.stereotype.Service

@Service
class OrderService(private val publisher: OrderEventsPublisher) {

    fun accept(order: OrderEvent) {
        publisher.publishAccepted(order)
    }
}
