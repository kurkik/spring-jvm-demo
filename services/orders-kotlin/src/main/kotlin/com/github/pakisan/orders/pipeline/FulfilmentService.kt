package com.github.pakisan.orders.pipeline

import com.github.pakisan.orders.pipeline.dto.OrderEvent
import com.github.pakisan.messaging.sns.ShipmentEvent
import com.github.pakisan.messaging.sns.ShipmentPublisher
import org.springframework.stereotype.Service

@Service
class FulfilmentService(private val shipmentPublisher: ShipmentPublisher) {

    fun fulfil(order: OrderEvent) {
        val shipment = ShipmentEvent(order.orderId, order.customer)
        shipmentPublisher.shipmentCreated(shipment)
        shipmentPublisher.shipmentAudited(shipment)
    }
}
