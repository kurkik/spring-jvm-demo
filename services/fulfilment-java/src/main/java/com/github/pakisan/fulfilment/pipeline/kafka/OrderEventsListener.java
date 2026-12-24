package com.github.pakisan.fulfilment.pipeline.kafka;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.fulfilment.pipeline.OrderService;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

@lombok.extern.slf4j.Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventsListener {

    /**
     * The type of a record that carries no {@code __TypeId__} header.
     */
    private static final String ORDER_EVENT =
            "spring.json.value.default.type=com.github.pakisan.fulfilment.pipeline.dto.OrderEvent";

    private final OrderService orderService;
    private final SqsTemplate sqsTemplate;

    @Value("${demo.sqs.fulfilment-queue}")
    private String fulfilmentQueue;

    /**
     * Call-chain forward: listener, {@link OrderService}, {@link OrderEventsPublisher}.
     */
    @KafkaListener(topics = "${demo.kafka.orders-created-topic}", groupId = "fulfilment-pipeline", containerFactory = "orderListenerContainerFactory",
            properties = ORDER_EVENT)
    public void onOrderCreated(OrderEvent order) {
        orderService.accept(order);
    }

    /**
     * Cross-protocol forward: Apache Kafka to Amazon SQS.
     */
    @KafkaListener(topics = Destinations.KAFKA_ORDERS_PAID, groupId = "fulfilment-pipeline", containerFactory = "orderListenerContainerFactory",
            properties = ORDER_EVENT)
    public void onOrderPaid(OrderEvent order) {
        sqsTemplate.send(to -> to.queue(fulfilmentQueue).payload(order));
    }

    /**
     * Refunded orders.
     */
    @KafkaListener(topics = "fulfilment.orders.refunded", groupId = "fulfilment-refunds", containerFactory = "orderListenerContainerFactory",
            properties = ORDER_EVENT)
    public void onOrderRefunded(OrderEvent order) {
        log.info("Order {} was refunded", order.orderId());
    }

    /**
     * Reply.
     */
    @KafkaListener(topics = Destinations.KAFKA_ORDERS_VALIDATE, groupId = "fulfilment-pipeline", containerFactory = "orderListenerContainerFactory",
            properties = ORDER_EVENT)
    @SendTo(Destinations.KAFKA_ORDERS_VALIDATED)
    public OrderEvent validate(OrderEvent order) {
        return new OrderEvent(order.orderId(), order.customer().strip(), order.amount());
    }

}
