package com.github.pakisan.fulfilment.messages.api.v1.pulsar;

import com.github.pakisan.fulfilment.messages.MessagesRouter;
import com.github.pakisan.fulfilment.messages.api.v1.dto.SendPublicMessageRequest;
import lombok.RequiredArgsConstructor;
import org.apache.pulsar.common.schema.SchemaType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.pulsar.annotation.PulsarListener;
import org.springframework.pulsar.annotation.PulsarReader;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class PulsarMessagesListener {

    private static final Logger log = LoggerFactory.getLogger(PulsarMessagesListener.class);
    @Autowired
    private MessagesRouter messagesRouter;

    @PulsarListener(topics = "fulfilment.messages.public", subscriptionName = "fulfilment-public-router", schemaType = SchemaType.JSON)
    public void listenRequest(SendPublicMessageRequest message) {
        log.info("Message {} received in topic {}", message.message(), "fulfilment.messages.public");
        messagesRouter.broadcast_string(message.message());
    }

    @PulsarReader(topics = "fulfilment.someTopic", startMessageId = "earliest", schemaType = SchemaType.JSON)
    public void listenString(SendPublicMessageRequest message) {
        log.info("Message {} received in topic {}", message.message(), "fulfilment.someTopic");
        messagesRouter.broadcast_string(message.message());
    }

}
