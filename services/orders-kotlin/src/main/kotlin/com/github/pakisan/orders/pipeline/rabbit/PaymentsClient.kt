package com.github.pakisan.orders.pipeline.rabbit

import com.github.pakisan.orders.pipeline.Destinations
import com.github.pakisan.orders.pipeline.dto.OrderEvent
import org.springframework.amqp.rabbit.core.RabbitTemplate
import org.springframework.stereotype.Service

@Service
class PaymentsClient(private val rabbitTemplate: RabbitTemplate) {

    /**
     * Request/reply over AMQP.
     */
    fun authorize(order: OrderEvent): Any? =
        rabbitTemplate.convertSendAndReceive(Destinations.RABBIT_PAYMENT_REQUESTS, order)
}
