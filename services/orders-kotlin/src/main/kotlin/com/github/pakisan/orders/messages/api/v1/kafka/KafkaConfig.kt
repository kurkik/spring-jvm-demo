package com.github.pakisan.orders.messages.api.v1.kafka

import com.github.pakisan.orders.messages.api.v1.dto.SendPublicMessageRequest
import com.github.pakisan.orders.messages.api.v1.kafka.dto.SendPublicMessageRequestDeserializer
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.annotation.EnableKafka
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaAdmin
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.support.serializer.JacksonJsonSerializer

@EnableKafka
@Configuration
class KafkaConfig(@Value("\${spring.kafka.bootstrap-servers}") private val bootstrapServers: String) {

    @Bean
    fun sendPublicMessageRequestProducerFactory(): ProducerFactory<String, SendPublicMessageRequest> =
        DefaultKafkaProducerFactory(
            mapOf<String, Any>(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to false,
            ),
            StringSerializer(),
            JacksonJsonSerializer<SendPublicMessageRequest>(),
        )

    @Bean
    fun sendPublicMessageRequestConsumerFactory(
        orderKafkaTemplate: KafkaTemplate<String, Any>,
    ): ConcurrentKafkaListenerContainerFactory<String, SendPublicMessageRequest> {
        val config = mapOf<String, Any>(
            ConsumerConfig.GROUP_ID_CONFIG to "orders-group",
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
        )

        return ConcurrentKafkaListenerContainerFactory<String, SendPublicMessageRequest>().apply {
            setConsumerFactory(
                DefaultKafkaConsumerFactory(config, StringDeserializer(), SendPublicMessageRequestDeserializer()),
            )
            // @SendTo needs a reply template
            setReplyTemplate(orderKafkaTemplate)
        }
    }

    /**
     * The factory of listeners that name none, the class-level ones among them.
     */
    @Bean
    fun kafkaListenerContainerFactory(
        consumerFactory: ConsumerFactory<Any, Any>,
        orderKafkaTemplate: KafkaTemplate<String, Any>,
    ): ConcurrentKafkaListenerContainerFactory<Any, Any> =
        ConcurrentKafkaListenerContainerFactory<Any, Any>().apply {
            setConsumerFactory(consumerFactory)
            setReplyTemplate(orderKafkaTemplate)
        }

    @Bean
    fun sendPublicMessageRequestKafkaTemplate(
        sendPublicMessageRequestProducerFactory: ProducerFactory<String, SendPublicMessageRequest>,
    ): KafkaTemplate<String, SendPublicMessageRequest> = KafkaTemplate(sendPublicMessageRequestProducerFactory)

    /**
     * Two partitions for the topics that are read or written by partition number, and a topic that the
     * `messages.\\d\\d+` pattern matches, there from the start so that it is subscribed at once.
     */
    @Bean
    fun partitionedTopics(): KafkaAdmin.NewTopics = KafkaAdmin.NewTopics(
        NewTopic("orders.topic-key-message-2", 2, 1.toShort()),
        NewTopic("orders.topic-key-message-3", 2, 1.toShort()),
        NewTopic("orders.messages.6", 2, 1.toShort()),
        NewTopic("orders.messages.7", 2, 1.toShort()),
        NewTopic("orders.messages.8", 2, 1.toShort()),
        NewTopic("orders.messages.10", 1, 1.toShort()),
    )
}
