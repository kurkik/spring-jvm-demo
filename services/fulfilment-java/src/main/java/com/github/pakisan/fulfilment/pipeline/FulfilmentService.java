package com.github.pakisan.fulfilment.pipeline;

import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import com.github.pakisan.messaging.sns.ShipmentEvent;
import com.github.pakisan.messaging.sns.ShipmentPublisher;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class FulfilmentService {

    private final ShipmentPublisher shipmentPublisher;

    public void fulfil(OrderEvent order) {
        shipmentPublisher.shipmentCreated(new ShipmentEvent(order.orderId(), order.customer()));
    }

    public void returned(OrderEvent order) {
        shipmentPublisher.shipmentReturned(new ShipmentEvent(order.orderId(), order.customer()));
    }

}
