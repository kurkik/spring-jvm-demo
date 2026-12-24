package com.github.pakisan.fulfilment.pipeline.jms;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import com.github.pakisan.fulfilment.pipeline.dto.PaymentResult;
import com.github.pakisan.messaging.sns.ShipmentEvent;
import lombok.RequiredArgsConstructor;
import org.apache.pulsar.client.api.Schema;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class DispatchListener {

    private final JmsTemplate jmsTemplate;
    private final PulsarTemplate<ShipmentEvent> pulsarTemplate;

    @Value("${demo.pulsar.tracking-topic}")
    private String trackingTopic;

    /**
     * Cross-protocol forward: JMS to Apache Pulsar.
     */
    @JmsListener(destination = Destinations.JMS_DISPATCH, concurrency = "1-3")
    public void dispatch(ShipmentEvent shipment) {
        pulsarTemplate.send(trackingTopic, shipment, Schema.JSON(ShipmentEvent.class));
    }

    /**
     * Reply.
     */
    @JmsListener(destination = "${demo.jms.quotes-queue}")
    @SendTo("fulfilment.shipping.quotes.replies")
    public PaymentResult quote(OrderEvent order) {
        return new PaymentResult(order.orderId(), true);
    }

    /**
     * Direct forward: JMS to JMS.
     */
    @JmsListener(destination = Destinations.JMS_AUDIT, selector = "priority IN ('high', 'urgent')")
    public void audit(ShipmentEvent shipment) {
        jmsTemplate.convertAndSend(Destinations.JMS_AUDIT_ARCHIVE, shipment);
    }

}
