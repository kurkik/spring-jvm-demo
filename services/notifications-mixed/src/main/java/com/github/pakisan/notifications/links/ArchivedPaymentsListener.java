package com.github.pakisan.notifications.links;

import com.github.pakisan.notifications.messages.api.v1.dto.SendPublicMessageRequest;
import com.github.pakisan.notifications.pipeline.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.annotation.Queue;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Announces the payments that the orders service archived.
 */
@Component
@RequiredArgsConstructor
public class ArchivedPaymentsListener {

    private final KafkaTemplate<String, SendPublicMessageRequest> kafkaTemplate;

    /**
     * Cross-service, cross-protocol forward: RabbitMQ (orders) to Apache Kafka (notifications).
     */
    @RabbitListener(queuesToDeclare = @Queue("orders.payments.archived"))
    public void onArchivedPayment(OrderEvent order) {
        kafkaTemplate.send("notifications.messages.public", new SendPublicMessageRequest(order.getOrderId()));
    }

}
