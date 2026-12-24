package com.github.pakisan.orders.messages

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service

@Service
class MessagesRouter(private val kafkaTemplate: KafkaTemplate<String, SendPublicMessageRequest>) {

    private val log = LoggerFactory.getLogger(javaClass)

    fun broadcastString(message: String) {
        log.info("broadcasting message {} to Apache Kafka", message)

        kafkaTemplate.send("orders.topic-key-message-0", SendPublicMessageRequest(message)).whenComplete { result, exception ->
            if (exception == null) {
                log.info("Message {} sent successfully with offset {}", message, result.recordMetadata.offset())
            } else {
                log.error("Error sent message {} because of error - {}", message, exception.message)
            }
        }

        kafkaTemplate.send("orders.topic-key-message-1", "", SendPublicMessageRequest(message))
        kafkaTemplate.send("orders.topic-key-message-2", 1, "", SendPublicMessageRequest(message))
        kafkaTemplate.send("orders.topic-key-message-3", 1, System.currentTimeMillis(), "", SendPublicMessageRequest(message))
    }

    fun broadcastInt(message: Int) {
        log.info("broadcasting message {} to Apache Kafka", message)

        kafkaTemplate.send("orders.messages.public.replies", SendPublicMessageRequest(message.toString()))
            .whenComplete { result, exception ->
                if (exception == null) {
                    log.info("Message {} sent successfully with offset {}", message, result.recordMetadata.offset())
                } else {
                    log.error("Error sent message {} because of error - {}", message, exception.message)
                }
            }
    }
}
