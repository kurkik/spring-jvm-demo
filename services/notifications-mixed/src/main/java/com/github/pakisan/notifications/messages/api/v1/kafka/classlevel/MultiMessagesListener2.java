package com.github.pakisan.notifications.messages.api.v1.kafka.classlevel;

import com.github.pakisan.notifications.messages.api.v1.dto.SendPublicMessageRequest;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

/**
 * This is a multi-messages listener 22222
 */
@KafkaListener(topics = {"notifications.messages.replies", "notifications.messages.replies-2"}, groupId = "notifications-replies_group")
@KafkaListener(topics = {"notifications.messages.replies-3"}, groupId = "notifications-replies_group_3")
@SendTo("notifications.replies")
@Component
public class MultiMessagesListener2 {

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
     * @param message message
     * @return message status
     */
    // Request-reply pattern
    @KafkaHandler
    public String listen(SendPublicMessageRequest message) {
        return message.message();
    }

}
