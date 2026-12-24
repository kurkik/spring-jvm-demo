package com.github.pakisan.fulfilment.pipeline.kafka;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OrderEventsPublisher {

    private final KafkaTemplate<String, Object> orderKafkaTemplate;

    public void publishAccepted(OrderEvent order) {
        orderKafkaTemplate.send(Destinations.KAFKA_ORDERS_ACCEPTED, order.orderId(), order);
    }

}
