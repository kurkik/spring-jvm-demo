package com.github.pakisan.fulfilment.pipeline.pulsar;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.messaging.sns.ShipmentEvent;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.schema.SchemaType;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.pulsar.annotation.PulsarListener;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.stereotype.Component;

@Component
public class TrackingListener {

    private final PulsarTemplate<ShipmentEvent> pulsarTemplate;
    private final ObjectProvider<SimpMessagingTemplate> messagingTemplate;

    public TrackingListener(
            PulsarTemplate<ShipmentEvent> pulsarTemplate,
            ObjectProvider<SimpMessagingTemplate> messagingTemplate
    ) {
        this.pulsarTemplate = pulsarTemplate;
        this.messagingTemplate = messagingTemplate;
    }

    /**
     * Cross-protocol forward: Apache Pulsar to STOMP.
     */
    @PulsarListener(
            topics = "${demo.pulsar.tracking-topic}",
            subscriptionName = "fulfilment-tracking-ui",
            schemaType = SchemaType.JSON
    )
    public void track(ShipmentEvent shipment) {
        messagingTemplate.getObject().convertAndSend(Destinations.STOMP_SHIPMENTS, shipment);
    }

    /**
     * Direct forward: Apache Pulsar to Apache Pulsar.
     */
    @PulsarListener(
            topics = "fulfilment.shipments.delivered",
            subscriptionName = "fulfilment-archiver",
            subscriptionType = SubscriptionType.Shared,
            schemaType = SchemaType.JSON,
            concurrency = "3"
    )
    public void archive(ShipmentEvent shipment) {
        pulsarTemplate.send(Destinations.PULSAR_ARCHIVE, shipment, Schema.JSON(ShipmentEvent.class));
    }

}
