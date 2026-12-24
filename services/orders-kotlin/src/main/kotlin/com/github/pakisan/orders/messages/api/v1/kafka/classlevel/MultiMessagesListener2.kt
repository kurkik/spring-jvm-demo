package com.github.pakisan.orders.messages.api.v1.kafka.classlevel

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.springframework.kafka.annotation.KafkaHandler
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.stereotype.Component

/**
 * This is a multi-messages listener 22222
 */
@KafkaListener(topics = ["orders.messages.replies", "orders.messages.replies-2"], groupId = "orders-replies_group")
@KafkaListener(topics = ["orders.messages.replies-3"], groupId = "orders-replies_group_3")
@SendTo("orders.replies")
@Component
class MultiMessagesListener2 {

    /**
     * This is a listener for String messages
     * @param string string message
     */
    @KafkaHandler
    fun listen(string: String): String = string

    /**
     * This is a listener for Integer messages
     * @param integer integer message
     */
    @KafkaHandler
    fun listen(@Payload integer: Int?): String = "ok"

    /**
     * This is a listener for SendPublicMessageRequest messages
     * @param message message
     * @return message status
     */
    // Request-reply pattern
    @KafkaHandler
    fun listen(message: SendPublicMessageRequest): String = message.message
}
