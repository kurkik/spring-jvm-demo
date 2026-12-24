package com.github.pakisan.fulfilment.pipeline.rabbit;

import com.github.pakisan.fulfilment.pipeline.Destinations;
import com.github.pakisan.fulfilment.pipeline.dto.OrderEvent;
import com.github.pakisan.fulfilment.pipeline.dto.PaymentResult;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PaymentsListener {

    private final AmqpTemplate amqpTemplate;
    private final KafkaTemplate<String, Object> orderKafkaTemplate;

    /**
     * Reply: the returned value goes to the request's {@code reply_to}.
     */
    @RabbitListener(queues = Destinations.RABBIT_PAYMENT_REQUESTS)
    public PaymentResult authorize(OrderEvent order) {
        return new PaymentResult(order.orderId(), order.amount() < 10_000);
    }

    /**
     * Cross-protocol forward: RabbitMQ to Apache Kafka.
     */
    @RabbitListener(queues = "${demo.rabbit.payments-confirmed-queue}")
    public void onPaymentConfirmed(OrderEvent order) {
        orderKafkaTemplate.send(Destinations.KAFKA_ORDERS_PAID, order);
    }

    /**
     * Direct forward: RabbitMQ to RabbitMQ through an exchange and a routing key.
     */
    @RabbitListener(queues = Destinations.RABBIT_PAYMENT_AUDIT)
    public void archive(OrderEvent order) {
        amqpTemplate.convertAndSend(Destinations.RABBIT_PAYMENTS_EXCHANGE, Destinations.RABBIT_ARCHIVED_KEY, order);
    }

}
