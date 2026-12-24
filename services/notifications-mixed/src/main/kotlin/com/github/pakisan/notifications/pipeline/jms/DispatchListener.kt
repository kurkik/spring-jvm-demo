package com.github.pakisan.notifications.pipeline.jms

import com.github.pakisan.notifications.pipeline.Destinations
import com.github.pakisan.notifications.pipeline.dto.OrderEvent
import com.github.pakisan.notifications.pipeline.dto.PaymentResult
import com.github.pakisan.messaging.sns.ShipmentEvent
import org.apache.pulsar.client.api.Schema
import org.springframework.beans.factory.annotation.Value
import org.springframework.jms.annotation.JmsListener
import org.springframework.jms.core.JmsTemplate
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.pulsar.core.PulsarTemplate
import org.springframework.stereotype.Component

@Component
class DispatchListener(
    private val jmsTemplate: JmsTemplate,
    private val pulsarTemplate: PulsarTemplate<ShipmentEvent>,
    @Value("\${demo.pulsar.tracking-topic}") private val trackingTopic: String,
) {

    /**
     * Cross-protocol forward: JMS to Apache Pulsar.
     */
    @JmsListener(destination = Destinations.JMS_DISPATCH, concurrency = "1-3")
    fun dispatch(shipment: ShipmentEvent) {
        pulsarTemplate.send(trackingTopic, shipment, Schema.JSON(ShipmentEvent::class.java))
    }

    /**
     * Reply.
     */
    @JmsListener(destination = "\${demo.jms.quotes-queue}")
    @SendTo("notifications.shipping.quotes.replies")
    fun quote(order: OrderEvent): PaymentResult = PaymentResult(order.orderId, true)

    /**
     * Direct forward: JMS to JMS.
     */
    @JmsListener(destination = Destinations.JMS_AUDIT, selector = "priority IN ('high', 'urgent')")
    fun audit(shipment: ShipmentEvent) {
        jmsTemplate.convertAndSend(Destinations.JMS_AUDIT_ARCHIVE, shipment)
    }
}
