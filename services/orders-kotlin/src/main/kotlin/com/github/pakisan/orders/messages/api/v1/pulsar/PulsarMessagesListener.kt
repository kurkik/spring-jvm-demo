package com.github.pakisan.orders.messages.api.v1.pulsar

import com.github.pakisan.orders.messages.MessagesRouter
import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.apache.pulsar.common.schema.SchemaType
import org.slf4j.LoggerFactory
import org.springframework.pulsar.annotation.PulsarListener
import org.springframework.pulsar.annotation.PulsarReader
import org.springframework.stereotype.Component

@Component
class PulsarMessagesListener(private val messagesRouter: MessagesRouter) {

    private val log = LoggerFactory.getLogger(javaClass)

    @PulsarListener(topics = ["orders.messages.public"], subscriptionName = "orders-public-router", schemaType = SchemaType.JSON)
    fun listenRequest(message: SendPublicMessageRequest) {
        log.info("Message {} received in topic {}", message.message, "orders.messages.public")
        messagesRouter.broadcastString(message.message)
    }

    @PulsarReader(topics = ["orders.someTopic"], startMessageId = "earliest", schemaType = SchemaType.JSON)
    fun listenString(message: SendPublicMessageRequest) {
        log.info("Message {} received in topic {}", message.message, "orders.someTopic")
        messagesRouter.broadcastString(message.message)
    }
}
