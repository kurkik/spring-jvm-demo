package com.github.pakisan.orders.messages.api.v1.kafka.dto

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import org.apache.kafka.common.serialization.Deserializer
import tools.jackson.module.kotlin.jacksonObjectMapper
import tools.jackson.module.kotlin.readValue

class SendPublicMessageRequestDeserializer : Deserializer<SendPublicMessageRequest> {

    private val objectMapper = jacksonObjectMapper()

    override fun deserialize(topic: String, data: ByteArray): SendPublicMessageRequest = objectMapper.readValue(data)
}
