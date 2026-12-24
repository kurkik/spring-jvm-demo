package com.github.pakisan.notifications.pipeline

import com.github.pakisan.notifications.pipeline.dto.OrderEvent
import com.github.pakisan.messaging.sns.ShipmentEvent
import com.github.pakisan.messaging.sns.ShipmentPublisher
import org.springframework.stereotype.Service

@Service
class FulfilmentService(private val shipmentPublisher: ShipmentPublisher) {

    fun fulfil(order: OrderEvent) {
        shipmentPublisher.shipmentCreated(ShipmentEvent(order.orderId, order.customer))
    }
}
