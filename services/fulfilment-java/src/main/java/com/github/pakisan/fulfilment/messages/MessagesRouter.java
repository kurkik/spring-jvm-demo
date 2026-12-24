package com.github.pakisan.fulfilment.messages;

import com.github.pakisan.fulfilment.messages.api.v1.dto.SendPublicMessageRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class MessagesRouter {

    private final KafkaTemplate<String, SendPublicMessageRequest> kafkaTemplate;

    public void broadcast_string(final String message) {
        log.info("broadcasting message {} to Apache Kafka", message);

        kafkaTemplate.send("fulfilment.topic-key-message-0", new SendPublicMessageRequest(message)).whenComplete((result, exception) -> {
            if (exception == null) {
                log.info("Message {} sent successfully with offset {}", message, result.getRecordMetadata().offset());
            } else {
                log.error("Error sent message {} because of error - {}", message, exception.getMessage());
            }
        });

        kafkaTemplate.send("fulfilment.topic-key-message-1", "", new SendPublicMessageRequest(message));
        kafkaTemplate.send("fulfilment.topic-key-message-2", 1, "", new SendPublicMessageRequest(message));
        kafkaTemplate.send("fulfilment.topic-key-message-3", 1, System.currentTimeMillis(), "", new SendPublicMessageRequest(message));
    }

    public void broadcast_int(final int message) {
        log.info("broadcasting message {} to Apache Kafka", message);

        kafkaTemplate.send("fulfilment.messages.public.replies", new SendPublicMessageRequest(String.valueOf(message))).whenComplete((result, exception) -> {
            if (exception == null) {
                log.info("Message {} sent successfully with offset {}", message, result.getRecordMetadata().offset());
            } else {
                log.error("Error sent message {} because of error - {}", message, exception.getMessage());
            }
        });
    }

}
