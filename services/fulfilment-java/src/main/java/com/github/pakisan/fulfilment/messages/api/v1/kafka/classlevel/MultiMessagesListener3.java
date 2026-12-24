package com.github.pakisan.fulfilment.messages.api.v1.kafka.classlevel;

import com.github.pakisan.fulfilment.messages.api.v1.dto.SendPublicMessageRequest;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * This is a multi-messages listener
 */
@KafkaListener(topics = {"fulfilment.messages"}, groupId = "fulfilment-audit_group")
@Component
public class MultiMessagesListener3 {

    /**
     * This is a listener for SendPublicMessageRequest messages
     */
    @KafkaHandler
    public void listen(SendPublicMessageRequest message) {}

}
