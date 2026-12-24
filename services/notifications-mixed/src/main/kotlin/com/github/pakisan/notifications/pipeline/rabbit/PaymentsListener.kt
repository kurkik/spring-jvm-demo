package com.github.pakisan.notifications.pipeline.rabbit

import com.github.pakisan.notifications.pipeline.Destinations
import com.github.pakisan.notifications.pipeline.dto.OrderEvent
import com.github.pakisan.notifications.pipeline.dto.PaymentResult
import org.springframework.amqp.core.AmqpTemplate
import org.springframework.amqp.rabbit.annotation.RabbitListener
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component

@Component
class PaymentsListener(
    private val amqpTemplate: AmqpTemplate,
    private val orderKafkaTemplate: KafkaTemplate<String, Any>,
) {

    /**
     * Reply: the returned value goes to the request's `reply_to`.
     */
    @RabbitListener(queues = [Destinations.RABBIT_PAYMENT_REQUESTS])
    fun authorize(order: OrderEvent): PaymentResult = PaymentResult(order.orderId, order.amount < 10_000)

    /**
     * Cross-protocol forward: RabbitMQ to Apache Kafka.
     */
    @RabbitListener(queues = ["\${demo.rabbit.payments-confirmed-queue}"])
    fun onPaymentConfirmed(order: OrderEvent) {
        orderKafkaTemplate.send(Destinations.KAFKA_ORDERS_PAID, order)
    }

    /**
     * Direct forward: RabbitMQ to RabbitMQ through an exchange and a routing key.
     */
    @RabbitListener(queues = [Destinations.RABBIT_PAYMENT_AUDIT])
    fun archive(order: OrderEvent) {
        amqpTemplate.convertAndSend(Destinations.RABBIT_PAYMENTS_EXCHANGE, Destinations.RABBIT_ARCHIVED_KEY, order)
    }
}
