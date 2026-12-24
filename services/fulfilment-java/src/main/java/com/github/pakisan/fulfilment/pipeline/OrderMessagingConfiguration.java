package com.github.pakisan.fulfilment.pipeline;

import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.util.Map;

/**
 * Beans the order pipeline needs to run against real brokers.
 */
@Configuration
public class OrderMessagingConfiguration {

    @Bean
    public ProducerFactory<String, Object> orderProducerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers
    ) {
        return new DefaultKafkaProducerFactory<>(
                // The broker creates a reply topic on the first send to it, which can leave an idempotent producer
                // stuck for two minutes on "out of order sequence number"
                Map.of("bootstrap.servers", bootstrapServers, "enable.idempotence", false),
                new StringSerializer(),
                new JacksonJsonSerializer<>()
        );
    }

    @Bean
    public KafkaTemplate<String, Object> orderKafkaTemplate(ProducerFactory<String, Object> orderProducerFactory) {
        return new KafkaTemplate<>(orderProducerFactory);
    }

    /**
     * A container factory with a reply template, which {@code @SendTo} needs.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> orderListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            KafkaTemplate<String, Object> orderKafkaTemplate
    ) {
        final var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        factory.setConsumerFactory(consumerFactory);
        factory.setReplyTemplate(orderKafkaTemplate);
        return factory;
    }

    @Bean
    public org.springframework.amqp.support.converter.MessageConverter rabbitJsonConverter() {
        return new org.springframework.amqp.support.converter.JacksonJsonMessageConverter();
    }

    @Bean
    public org.springframework.jms.support.converter.MessageConverter jmsJsonConverter() {
        final var converter = new org.springframework.jms.support.converter.JacksonJsonMessageConverter();
        converter.setTypeIdPropertyName("_type");
        // Text, so the messages can be read with the broker's own tools
        converter.setTargetType(org.springframework.jms.support.converter.MessageType.TEXT);
        return converter;
    }

    @Bean
    public Queue paymentRequestsQueue() {
        return new Queue(Destinations.RABBIT_PAYMENT_REQUESTS);
    }

    @Bean
    public Queue paymentsConfirmedQueue(@Value("${demo.rabbit.payments-confirmed-queue}") String name) {
        return new Queue(name);
    }

    @Bean
    public Queue paymentAuditQueue() {
        return new Queue(Destinations.RABBIT_PAYMENT_AUDIT);
    }

    @Bean
    public Queue archivedPaymentsQueue() {
        return new Queue(Destinations.RABBIT_ARCHIVED_KEY);
    }

    @Bean
    public DirectExchange paymentsExchange() {
        return new DirectExchange(Destinations.RABBIT_PAYMENTS_EXCHANGE);
    }

    @Bean
    public Binding archivedPaymentsBinding(Queue archivedPaymentsQueue, DirectExchange paymentsExchange) {
        return BindingBuilder.bind(archivedPaymentsQueue).to(paymentsExchange).with(Destinations.RABBIT_ARCHIVED_KEY);
    }

}
