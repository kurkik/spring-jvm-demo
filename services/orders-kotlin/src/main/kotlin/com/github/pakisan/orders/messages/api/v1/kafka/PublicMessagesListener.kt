package com.github.pakisan.orders.messages.api.v1.kafka

import com.github.pakisan.orders.messages.MessagesRouter
import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.stereotype.Component

@Component
class PublicMessagesListener(private val messagesRouter: MessagesRouter) {

    private val log = LoggerFactory.getLogger(javaClass)

    /**
     * Call-chain forward: every public message is fanned out by [MessagesRouter].
     */
    @KafkaListener(
        topics = ["orders.messages.public"],
        groupId = "orders-public-router",
        containerFactory = "sendPublicMessageRequestConsumerFactory",
    )
    fun listen(message: SendPublicMessageRequest) {
        log.info("Message {} received in topic {}", message.message, "orders.messages.public")
        messagesRouter.broadcastString(message.message)
    }

    @SendTo("orders.messages.public.replies") // https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html
    @KafkaListener(
        topics = ["orders.messages.public"],
        groupId = "orders-public-replier",
        containerFactory = "sendPublicMessageRequestConsumerFactory",
    )
    fun listenAndReply(message: SendPublicMessageRequest): SendPublicMessageRequest {
        log.info("Message {} received in topic {}", message.message, "orders.messages.public")
        return SendPublicMessageRequest("${message.message} (replied)")
    }
}
