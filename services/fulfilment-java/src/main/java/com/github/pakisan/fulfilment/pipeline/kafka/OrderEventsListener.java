package com.github.pakisan.fulfilment.pipeline.kafka;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.fulfilment.pipeline.OrderService;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class OrderEventsListener {

    /**
     * The type of a record that carries no {@code __TypeId__} header.
     */
    private static final String ORDER_EVENT =
            "spring.json.value.default.type=com.github.pakisan.fulfilment.pipeline.dto.OrderEvent";

    private final OrderService orderService;


    /**
     * Call-chain forward: listener, {@link OrderService}, {@link OrderEventsPublisher}.
     */
    @KafkaListener(topics = "${demo.kafka.orders-created-topic}", groupId = "fulfilment-pipeline", containerFactory = "orderListenerContainerFactory",
            properties = ORDER_EVENT)
    public void onOrderCreated(OrderEvent order) {
        orderService.accept(order);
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
