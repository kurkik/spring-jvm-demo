package com.github.pakisan.fulfilment.pipeline.kafka;

import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Takes over the orders that the orders service accepted.
 */
@Component
@RequiredArgsConstructor
public class IntakeListener {

    private final SqsTemplate sqsTemplate;

    @Value("${demo.sqs.fulfilment-queue}")
    private String fulfilmentQueue;

    /**
     * Cross-service, cross-protocol forward: Apache Kafka (orders) to Amazon SQS (fulfilment).
     */
    @KafkaListener(
            topics = "orders.accepted",
            groupId = "fulfilment-intake",
            containerFactory = "orderListenerContainerFactory",
            // The type header names a class of the orders service
            properties = {
                    "spring.json.use.type.headers=false",
                    "spring.json.value.default.type=com.github.pakisan.fulfilment.pipeline.dto.OrderEvent"
            }
    )
    public void onOrderAccepted(OrderEvent order) {
        sqsTemplate.send(to -> to.queue(fulfilmentQueue).payload(order));
    }

}
