package com.github.pakisan.notifications.messages.api.v1.kafka.classlevel;

import com.github.pakisan.notifications.messages.api.v1.dto.SendPublicMessageRequest;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Headers;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * This is a multi-messages listener
 */
@KafkaListener(topics = {"notifications.messages"}, groupId = "notifications-headers_group")
@Component
public class MultiMessagesListener4 {

    /**
     * This is a listener for SendPublicMessageRequest messages
     */
    @KafkaHandler
    public void listen(
            @Headers Map<String, Object> headers,
            @Payload SendPublicMessageRequest message
    ) {}

}
