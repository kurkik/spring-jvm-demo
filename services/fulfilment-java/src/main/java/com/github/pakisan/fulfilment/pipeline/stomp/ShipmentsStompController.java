package com.github.pakisan.fulfilment.pipeline.stomp;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.messaging.sns.ShipmentEvent;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Controller;

@Controller
public class ShipmentsStompController {

    private final ObjectProvider<SimpMessagingTemplate> messagingTemplate;

    public ShipmentsStompController(ObjectProvider<SimpMessagingTemplate> messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
    }

    /**
     * Reply.
     */
    @MessageMapping("/fulfilment/shipments.status")
    @SendTo("/topic/fulfilment/shipments.status")
    public ShipmentEvent status(ShipmentEvent request) {
        return request;
    }

    /**
     * Direct forward: STOMP to STOMP.
     */
    @MessageMapping("/fulfilment/shipments.redirect")
    public void redirect(ShipmentEvent shipment) {
        messagingTemplate.getObject().convertAndSend(Destinations.STOMP_SHIPMENTS, shipment);
    }

}
