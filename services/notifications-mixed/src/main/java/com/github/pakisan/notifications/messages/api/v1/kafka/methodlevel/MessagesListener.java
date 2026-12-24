package com.github.pakisan.notifications.messages.api.v1.kafka.methodlevel;

import com.github.pakisan.notifications.messages.api.v1.dto.SendPublicMessageRequest;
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
            topics = "notifications.messages.public",
            groupId = "notifications-public-audit",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public void method_listen(SendPublicMessageRequest message) {
        log.info("Message {} received in topic {}", message.message(), "notifications.messages.public");
    }

    @KafkaListener(
            topics = "notifications.methodLevel.messages.1",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    @KafkaListener(
            topics = "notifications.messages.public",
            // A group of its own: the class-level listener reads this topic in the default group
            groupId = "notifications-public-methods",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    @KafkaListener(
            topics = "notifications.methodLevel.messages.2",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public void method_listen_1_2(ConsumerRecord<String, SendPublicMessageRequest> message) {
        log.info("Message received in topic {}", "notifications.messages.public");
    }

    @KafkaListeners({
            @KafkaListener(
                    topics = "notifications.methodLevel.messages.3",
                    containerFactory = "sendPublicMessageRequestConsumerFactory"
            ),
            @KafkaListener(
                    topics = "notifications.methodLevel.messages.4",
                    containerFactory = "sendPublicMessageRequestConsumerFactory"
            )
    })
    public void method_listens_3_4(ConsumerRecord<String, SendPublicMessageRequest> message) {
        log.info("Message received in topic {}", "notifications.messages.public");
    }

    @KafkaListener(
            topics = "notifications.methodLevel.messages.6",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    public void method_listen_6(ConsumerRecord<String, SendPublicMessageRequest> message) {
        log.info("Message received in topic {}", "notifications.methodLevel.messages.6");
    }

    @KafkaListener(
            topics = "notifications.methodLevel.messages.5",
            containerFactory = "sendPublicMessageRequestConsumerFactory"
    )
    @SendTo("notifications.messages.public.replies") // https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html
    public SendPublicMessageRequest method_listenAndReply(
            SendPublicMessageRequest message
    ) {
        log.info("Message {} received in topic {}", message.message(), "notifications.messages.public");
        return new SendPublicMessageRequest(message.message() + " (replied)");
    }

}
