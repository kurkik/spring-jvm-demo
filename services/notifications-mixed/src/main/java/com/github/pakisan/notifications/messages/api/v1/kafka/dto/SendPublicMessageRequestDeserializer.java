package com.github.pakisan.notifications.messages.api.v1.kafka.dto;

import com.github.pakisan.notifications.messages.api.v1.dto.SendPublicMessageRequest;
import org.apache.kafka.common.serialization.Deserializer;
import tools.jackson.databind.ObjectMapper;

public class SendPublicMessageRequestDeserializer implements Deserializer<SendPublicMessageRequest> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public SendPublicMessageRequest deserialize(String topic, byte[] data) {
        return objectMapper.readValue(data, SendPublicMessageRequest.class);
    }

}
