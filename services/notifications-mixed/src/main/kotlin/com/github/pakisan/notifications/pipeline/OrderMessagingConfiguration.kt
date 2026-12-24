package com.github.pakisan.notifications.pipeline

import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.amqp.core.Binding
import org.springframework.amqp.core.BindingBuilder
import org.springframework.amqp.core.DirectExchange
import org.springframework.amqp.core.Queue
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jms.support.converter.MessageType
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.support.serializer.JacksonJsonSerializer

/**
 * Beans the order pipeline needs to run against real brokers.
 */
@Configuration
class OrderMessagingConfiguration {

    @Bean
    fun orderProducerFactory(
        @Value("\${spring.kafka.bootstrap-servers}") bootstrapServers: String,
    ): ProducerFactory<String, Any> = DefaultKafkaProducerFactory(
        // The broker creates a reply topic on the first send to it, which can leave an idempotent producer
        // stuck for two minutes on "out of order sequence number"
        mapOf<String, Any>("bootstrap.servers" to bootstrapServers, "enable.idempotence" to false),
        StringSerializer(),
        JacksonJsonSerializer<Any>(),
    )

    @Bean
    fun orderKafkaTemplate(orderProducerFactory: ProducerFactory<String, Any>): KafkaTemplate<String, Any> =
        KafkaTemplate(orderProducerFactory)

    /**
     * A container factory with a reply template, which `@SendTo` needs.
     */
    @Bean
    fun orderListenerContainerFactory(
        consumerFactory: ConsumerFactory<Any, Any>,
        orderKafkaTemplate: KafkaTemplate<String, Any>,
    ): ConcurrentKafkaListenerContainerFactory<Any, Any> =
        ConcurrentKafkaListenerContainerFactory<Any, Any>().apply {
            setConsumerFactory(consumerFactory)
            setReplyTemplate(orderKafkaTemplate)
        }

    @Bean
    fun rabbitJsonConverter(): org.springframework.amqp.support.converter.MessageConverter =
        JacksonJsonMessageConverter()

    @Bean
    fun jmsJsonConverter(): org.springframework.jms.support.converter.MessageConverter =
        org.springframework.jms.support.converter.JacksonJsonMessageConverter().apply {
            setTypeIdPropertyName("_type")
            // Text, so the messages can be read with the broker's own tools
            setTargetType(MessageType.TEXT)
        }

    @Bean
    fun paymentRequestsQueue() = Queue(Destinations.RABBIT_PAYMENT_REQUESTS)

    @Bean
    fun paymentsConfirmedQueue(@Value("\${demo.rabbit.payments-confirmed-queue}") name: String) = Queue(name)

    @Bean
    fun paymentAuditQueue() = Queue(Destinations.RABBIT_PAYMENT_AUDIT)

    @Bean
    fun archivedPaymentsQueue() = Queue(Destinations.RABBIT_ARCHIVED_KEY)

    @Bean
    fun paymentsExchange() = DirectExchange(Destinations.RABBIT_PAYMENTS_EXCHANGE)

    @Bean
    fun archivedPaymentsBinding(archivedPaymentsQueue: Queue, paymentsExchange: DirectExchange): Binding =
        BindingBuilder.bind(archivedPaymentsQueue).to(paymentsExchange).with(Destinations.RABBIT_ARCHIVED_KEY)
}
