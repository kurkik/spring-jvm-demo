package com.github.pakisan.messaging.sns;

import io.awspring.cloud.sns.core.SnsNotification;
import io.awspring.cloud.sns.core.SnsTemplate;
import org.springframework.stereotype.Service;

@Service
public class ShipmentPublisher {

    private final SnsTemplate snsTemplate;

    public ShipmentPublisher(SnsTemplate snsTemplate) {
        this.snsTemplate = snsTemplate;
    }

    public void shipmentCreated(ShipmentEvent shipment) {
        snsTemplate.sendNotification(SnsTopics.SHIPMENTS, shipment, "Shipment created");
    }

    public void shipmentOrdered(ShipmentEvent shipment) {
        snsTemplate.sendNotification(
                SnsTopics.SHIPMENTS_ORDERED,
                SnsNotification.builder(shipment)
                        .groupId(shipment.orderId())
                        .deduplicationId(shipment.orderId())
                        .build()
        );
    }

    public void shipmentReturned(ShipmentEvent shipment) {
        snsTemplate.sendNotification(SnsTopics.SHIPMENTS_RETURNED, shipment, "Shipment returned");
    }

    public void shipmentDelayed(ShipmentEvent shipment) {
        snsTemplate.sendNotification(SnsTopics.SHIPMENTS_DELAYED, shipment, "Shipment delayed");
    }

    public void shipmentAudited(ShipmentEvent shipment) {
        snsTemplate.convertAndSend(SnsTopics.SHIPMENTS_AUDIT, shipment);
    }

}
