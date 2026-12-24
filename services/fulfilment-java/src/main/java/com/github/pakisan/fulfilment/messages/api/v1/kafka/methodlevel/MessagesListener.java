package com.github.pakisan.fulfilment.messages.api.v1.kafka.methodlevel;

import com.github.pakisan.fulfilment.messages.api.v1.dto.SendPublicMessageRequest;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListeners;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class MessagesListener {

    @KafkaListener(
            topics = "fulfilment.messages.public",
            groupId = "fulfilment-public-audit",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public void method_listen(SendPublicMessageRequest message) {
        log.info("Message {} received in topic {}", message.message(), "fulfilment.messages.public");
    }

    @KafkaListener(
            topics = "fulfilment.methodLevel.messages.1",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    @KafkaListener(
            topics = "fulfilment.messages.public",
            // A group of its own: the class-level listener reads this topic in the default group
            groupId = "fulfilment-public-methods",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    @KafkaListener(
            topics = "fulfilment.methodLevel.messages.2",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public void method_listen_1_2(ConsumerRecord<String, SendPublicMessageRequest> message) {
        log.info("Message received in topic {}", "fulfilment.messages.public");
    }

    @KafkaListeners({
            @KafkaListener(
                    topics = "fulfilment.methodLevel.messages.3",
                    containerFactory = "sendPublicMessageRequestConsumerFactory"
            ),
            @KafkaListener(
                    topics = "fulfilment.methodLevel.messages.4",
                    containerFactory = "sendPublicMessageRequestConsumerFactory"
            )
    })
    public void method_listens_3_4(ConsumerRecord<String, SendPublicMessageRequest> message) {
        log.info("Message received in topic {}", "fulfilment.messages.public");
    }

    @KafkaListener(
            topics = "fulfilment.methodLevel.messages.6",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public void method_listen_6(ConsumerRecord<String, SendPublicMessageRequest> message) {
        log.info("Message received in topic {}", "fulfilment.methodLevel.messages.6");
    }

    @KafkaListener(
            topics = "fulfilment.methodLevel.messages.5",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    @SendTo("fulfilment.messages.public.replies") // https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html
    public SendPublicMessageRequest method_listenAndReply(
            SendPublicMessageRequest message
    ) {
        log.info("Message {} received in topic {}", message.message(), "fulfilment.messages.public");
        return new SendPublicMessageRequest(message.message() + " (replied)");
    }

}
