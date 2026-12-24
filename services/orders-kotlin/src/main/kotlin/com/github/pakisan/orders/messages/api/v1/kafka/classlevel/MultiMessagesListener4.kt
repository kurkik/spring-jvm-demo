package com.github.pakisan.orders.messages.api.v1.kafka.classlevel

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.springframework.kafka.annotation.KafkaHandler
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.messaging.handler.annotation.Headers
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.stereotype.Component

/**
 * This is a multi-messages listener
 */
@KafkaListener(topics = ["orders.messages"], groupId = "orders-headers_group")
@Component
class MultiMessagesListener4 {

    /**
     * This is a listener for SendPublicMessageRequest messages
     */
    @KafkaHandler
    fun listen(
        @Headers headers: Map<String, Any>,
        @Payload message: SendPublicMessageRequest,
    ) {
    }
}
