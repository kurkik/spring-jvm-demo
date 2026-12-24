package com.github.pakisan.fulfilment.pipeline;

import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import com.github.pakisan.fulfilment.pipeline.kafka.OrderEventsPublisher;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderEventsPublisher publisher;

    public void accept(OrderEvent order) {
        publisher.publishAccepted(order);
    }

}
