package com.github.pakisan.notifications.links

import com.github.pakisan.messaging.sns.ShipmentEvent
import org.apache.pulsar.common.schema.SchemaType
import org.springframework.beans.factory.ObjectProvider
import org.springframework.messaging.simp.SimpMessagingTemplate
import org.springframework.pulsar.annotation.PulsarListener
import org.springframework.stereotype.Component

/**
 * Shows the shipments that the fulfilment service archived.
 */
@Component
class ArchivedShipmentsListener(private val messagingTemplate: ObjectProvider<SimpMessagingTemplate>) {

    /**
     * Cross-service, cross-protocol forward: Apache Pulsar (fulfilment) to STOMP (notifications).
     */
    @PulsarListener(
        topics = ["persistent://public/default/fulfilment.shipments.archive"],
        subscriptionName = "notifications-archive",
        schemaType = SchemaType.JSON,
    )
    fun onArchived(shipment: ShipmentEvent) {
        messagingTemplate.getObject().convertAndSend("/topic/notifications/shipments", shipment)
    }
}
