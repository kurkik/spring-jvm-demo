package com.github.pakisan.orders.messages.api.v1.kafka.classlevel

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.springframework.kafka.annotation.KafkaHandler
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

/**
 * This is a multi-messages listener
 */
@KafkaListener(topics = ["orders.messages"], groupId = "orders-audit_group")
@Component
class MultiMessagesListener3 {

    /**
     * This is a listener for SendPublicMessageRequest messages
     */
    @KafkaHandler
    fun listen(message: SendPublicMessageRequest) {
    }
}
