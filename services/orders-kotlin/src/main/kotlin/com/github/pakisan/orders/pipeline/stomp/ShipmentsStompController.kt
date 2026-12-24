package com.github.pakisan.orders.pipeline.stomp

import com.github.pakisan.orders.pipeline.Destinations
import com.github.pakisan.messaging.sns.ShipmentEvent
import org.springframework.beans.factory.ObjectProvider
import org.springframework.messaging.handler.annotation.MessageMapping
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.messaging.simp.SimpMessagingTemplate
import org.springframework.stereotype.Controller

@Controller
class ShipmentsStompController(private val messagingTemplate: ObjectProvider<SimpMessagingTemplate>) {

    /**
     * Reply.
     */
    @MessageMapping("/orders/shipments.status")
    @SendTo("/topic/orders/shipments.status")
    fun status(request: ShipmentEvent): ShipmentEvent = request

    /**
     * Direct forward: STOMP to STOMP.
     */
    @MessageMapping("/orders/shipments.redirect")
    fun redirect(shipment: ShipmentEvent) {
        messagingTemplate.getObject().convertAndSend(Destinations.STOMP_SHIPMENTS, shipment)
    }
}
