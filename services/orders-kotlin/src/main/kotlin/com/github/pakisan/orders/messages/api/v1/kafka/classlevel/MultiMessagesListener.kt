package com.github.pakisan.orders.messages.api.v1.kafka.classlevel

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.springframework.kafka.annotation.KafkaHandler
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.annotation.KafkaListeners
import org.springframework.kafka.annotation.TopicPartition
import org.springframework.messaging.handler.annotation.Header
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.messaging.handler.annotation.SendTo
import org.springframework.stereotype.Component

/**
 * This is a multi-messages listener
 */
// Listeners assigned to partitions keep a group of their own: they are no members of a subscribing group
@KafkaListeners(
    KafkaListener(topics = ["orders.messages.1"], groupId = "orders-group_1"),
    KafkaListener(topics = ["orders.messages.2"], groupId = "orders-group_2"),
    KafkaListener(topics = ["orders.messages.3", "orders.messages.4"], groupId = "orders-group_3"),
    KafkaListener(topicPattern = "orders\\.messages\\.\\d\\d+"),
    KafkaListener(
        groupId = "orders-partitions_group",
        topicPartitions = [TopicPartition(topic = "orders.messages.6", partitions = ["0", "1"])],
    ),
    KafkaListener(
        groupId = "orders-partitions_group",
        topicPartitions = [
            TopicPartition(topic = "orders.messages.7", partitions = ["0", "1"]),
            TopicPartition(topic = "orders.messages.8", partitions = ["0", "1"]),
        ],
    ),
    KafkaListener(topics = ["\${kafka.messages.topic-name}"]),
    KafkaListener(topics = ["\${kafka.messages.replies.topic-name:default messages}"]),
    KafkaListener(topics = ["#{T(com.github.pakisan.orders.messages.api.v1.kafka.classlevel.MultiMessagesListener).PUBLIC_MESSAGES}"]),
)
@SendTo("orders.messages.replies")
@Component
class MultiMessagesListener {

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
     *
     * @param key message key
     * @param message message
     * @return message status
     */
    @KafkaHandler
    fun listenAndReply(
        @Header(name = "kafka_receivedMessageKey", required = false) key: String?,
        @Payload message: SendPublicMessageRequest,
    ): SendPublicMessageRequest = SendPublicMessageRequest("${message.message} (replied)")

    companion object {
        const val PUBLIC_MESSAGES = "orders.messages.public"
    }
}
