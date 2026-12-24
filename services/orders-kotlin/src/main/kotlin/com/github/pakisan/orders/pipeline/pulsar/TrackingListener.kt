package com.github.pakisan.orders.pipeline.pulsar

import com.github.pakisan.orders.pipeline.Destinations
import com.github.pakisan.messaging.sns.ShipmentEvent
import org.apache.pulsar.client.api.Schema
import org.apache.pulsar.client.api.SubscriptionType
import org.apache.pulsar.common.schema.SchemaType
import org.springframework.beans.factory.ObjectProvider
import org.springframework.messaging.simp.SimpMessagingTemplate
import org.springframework.pulsar.annotation.PulsarListener
import org.springframework.pulsar.core.PulsarTemplate
import org.springframework.stereotype.Component

@Component
class TrackingListener(
    private val pulsarTemplate: PulsarTemplate<ShipmentEvent>,
    private val messagingTemplate: ObjectProvider<SimpMessagingTemplate>,
) {

    /**
     * Cross-protocol forward: Apache Pulsar to STOMP.
     */
    @PulsarListener(
        topics = ["\${demo.pulsar.tracking-topic}"],
        subscriptionName = "orders-tracking-ui",
        schemaType = SchemaType.JSON,
    )
    fun track(shipment: ShipmentEvent) {
        messagingTemplate.getObject().convertAndSend(Destinations.STOMP_SHIPMENTS, shipment)
    }

    /**
     * Direct forward: Apache Pulsar to Apache Pulsar.
     */
    @PulsarListener(
        topics = ["orders.shipments.delivered"],
        subscriptionName = "orders-archiver",
        subscriptionType = [SubscriptionType.Shared],
        schemaType = SchemaType.JSON,
        concurrency = "3",
    )
    fun archive(shipment: ShipmentEvent) {
        pulsarTemplate.send(Destinations.PULSAR_ARCHIVE, shipment, Schema.JSON(ShipmentEvent::class.java))
    }
}
