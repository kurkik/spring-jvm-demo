package com.github.pakisan.fulfilment.pipeline.rabbit;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class PaymentsClient {

    private final RabbitTemplate rabbitTemplate;

    /**
     * Request/reply over AMQP.
     */
    public Object authorize(OrderEvent order) {
        return rabbitTemplate.convertSendAndReceive(Destinations.RABBIT_PAYMENT_REQUESTS, order);
    }

}
