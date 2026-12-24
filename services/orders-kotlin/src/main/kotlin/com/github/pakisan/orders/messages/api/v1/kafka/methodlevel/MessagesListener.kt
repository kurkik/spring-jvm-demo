package com.github.pakisan.orders.messages.api.v1.kafka.methodlevel

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.annotation.KafkaListeners
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.stereotype.Component

@Component
class MessagesListener {

    private val log = LoggerFactory.getLogger(javaClass)

    @KafkaListener(
        topics = ["orders.messages.public"],
        groupId = "orders-public-audit",
        containerFactory = "sendPublicMessageRequestConsumerFactory",
    )
    fun methodListen(message: SendPublicMessageRequest) {
        log.info("Message {} received in topic {}", message.message, "orders.messages.public")
    }

    @KafkaListener(topics = ["orders.methodLevel.messages.1"], containerFactory = "sendPublicMessageRequestConsumerFactory")
    @KafkaListener(
        topics = ["orders.messages.public"],
        // A group of its own: the class-level listener reads this topic in the default group
        groupId = "orders-public-methods",
        containerFactory = "sendPublicMessageRequestConsumerFactory",
    )
    @KafkaListener(topics = ["orders.methodLevel.messages.2"], containerFactory = "sendPublicMessageRequestConsumerFactory")
    fun methodListen12(message: ConsumerRecord<String, SendPublicMessageRequest>) {
        log.info("Message received in topic {}", "orders.messages.public")
    }

    @KafkaListeners(
        KafkaListener(topics = ["orders.methodLevel.messages.3"], containerFactory = "sendPublicMessageRequestConsumerFactory"),
        KafkaListener(topics = ["orders.methodLevel.messages.4"], containerFactory = "sendPublicMessageRequestConsumerFactory"),
    )
    fun methodListens34(message: ConsumerRecord<String, SendPublicMessageRequest>) {
        log.info("Message received in topic {}", "orders.messages.public")
    }

    @KafkaListener(topics = ["orders.methodLevel.messages.6"], containerFactory = "sendPublicMessageRequestConsumerFactory")
    fun methodListen6(message: ConsumerRecord<String, SendPublicMessageRequest>) {
        log.info("Message received in topic {}", "orders.methodLevel.messages.6")
    }

    @KafkaListener(topics = ["orders.methodLevel.messages.5"], containerFactory = "sendPublicMessageRequestConsumerFactory")
    @SendTo("orders.messages.public.replies") // https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html
    fun methodListenAndReply(message: SendPublicMessageRequest): SendPublicMessageRequest {
        log.info("Message {} received in topic {}", message.message, "orders.messages.public")
        return SendPublicMessageRequest("${message.message} (replied)")
    }
}
