package com.github.pakisan.orders.messages.api.v1.kafka

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.springframework.kafka.annotation.KafkaHandler
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

@KafkaListener(topics = ["orders.topic.name"], groupId = "orders-example_group")
@Component
class Example {

    /**
     * This is a listener for SendPublicMessageRequest messages
     */
    @KafkaHandler
    fun listen(message: SendPublicMessageRequest) {
    }
}
