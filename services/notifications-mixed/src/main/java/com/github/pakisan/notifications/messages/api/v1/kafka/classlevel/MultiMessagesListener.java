package com.github.pakisan.notifications.messages.api.v1.kafka.classlevel;

import com.github.pakisan.notifications.messages.api.v1.dto.SendPublicMessageRequest;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListeners;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

/**
 * This is a multi-messages listener
 */
// Listeners assigned to partitions keep a group of their own: they are no members of a subscribing group
@KafkaListeners({
        @KafkaListener(topics = "notifications.messages.1", groupId = "notifications-group_1"),
        @KafkaListener(topics = {"notifications.messages.2"}, groupId = "notifications-group_2"),
        @KafkaListener(topics = {"notifications.messages.3", "notifications.messages.4"}, groupId = "notifications-group_3"),
        @KafkaListener(topicPattern = "notifications\\.messages\\.\\d\\d+"),
        @KafkaListener(groupId = "notifications-partitions_group", topicPartitions = @TopicPartition(topic = "notifications.messages.6", partitions = {"0", "1"})),
        @KafkaListener(groupId = "notifications-partitions_group", topicPartitions = {
                @TopicPartition(topic = "notifications.messages.7", partitions = {"0", "1"}),
                @TopicPartition(topic = "notifications.messages.8", partitions = {"0", "1"})
        }),
        @KafkaListener(topics = "${kafka.messages.topic-name}"),
        @KafkaListener(topics = "${kafka.messages.replies.topic-name:default messages}"),
        @KafkaListener(topics = "#{T(com.github.pakisan.notifications.messages.api.v1.kafka.classlevel.MultiMessagesListener).PUBLIC_MESSAGES}")
})
@SendTo("notifications.messages.replies")
@Component
public class MultiMessagesListener {

    public static final String PUBLIC_MESSAGES = "notifications.messages.public";

    /**
     * This is a listener for String messages
     * @param string string message
     */
    @KafkaHandler
    public String listen(String string) {
        return string;
    }

    /**
     * This is a listener for Integer messages
     * @param integer integer message
     */
    @KafkaHandler
    public String listen(@Payload Integer integer) {
        return "ok";
    }

    /**
     * This is a listener for SendPublicMessageRequest messages
     *
     * @param key message key
     * @param message message
     * @return message status
     */
    @KafkaHandler
    public SendPublicMessageRequest listenAndReply(
            @Header(name = "kafka_receivedMessageKey", required = false) String key,
            @Payload SendPublicMessageRequest message
    ) {
        return new SendPublicMessageRequest(message.message() + " (replied)");
    }

}
