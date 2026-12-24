package com.github.pakisan.fulfilment.messages.api.v1.kafka;

import com.github.pakisan.fulfilment.messages.MessagesRouter;
import com.github.pakisan.fulfilment.messages.api.v1.dto.SendPublicMessageRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class PublicMessagesListener {

    private final MessagesRouter messagesRouter;

    /**
     * Call-chain forward: every public message is fanned out by {@link MessagesRouter}.
     */
    @KafkaListener(
            topics = "fulfilment.messages.public",
            groupId = "fulfilment-public-router",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public void listen(SendPublicMessageRequest message) {
        log.info("Message {} received in topic {}", message.message(), "fulfilment.messages.public");
        messagesRouter.broadcast_string(message.message());
    }

    @SendTo("fulfilment.messages.public.replies") // https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html
    @KafkaListener(
            topics = "fulfilment.messages.public",
            groupId = "fulfilment-public-replier",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public SendPublicMessageRequest listenAndReply(SendPublicMessageRequest message) {
        log.info("Message {} received in topic {}", message.message(), "fulfilment.messages.public");
        return new SendPublicMessageRequest(message.message() + " (replied)");
    }

}
