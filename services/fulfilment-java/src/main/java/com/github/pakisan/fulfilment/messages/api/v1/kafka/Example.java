package com.github.pakisan.fulfilment.messages.api.v1.kafka;

import com.github.pakisan.fulfilment.messages.api.v1.dto.SendPublicMessageRequest;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@KafkaListener(topics = "fulfilment.topic.name", groupId = "fulfilment-example_group")
@Component
public class Example {

    /**
     * This is a listener for SendPublicMessageRequest messages
     */
    @KafkaHandler
    public void listen(SendPublicMessageRequest message) {}

}
