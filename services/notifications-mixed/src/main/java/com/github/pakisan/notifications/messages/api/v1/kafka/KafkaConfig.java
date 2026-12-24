package com.github.pakisan.notifications.messages.api.v1.kafka;

import com.github.pakisan.notifications.messages.api.v1.dto.SendPublicMessageRequest;
import com.github.pakisan.notifications.messages.api.v1.kafka.dto.SendPublicMessageRequestDeserializer;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.util.HashMap;

@EnableKafka
@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, SendPublicMessageRequest> sendPublicMessageRequestProducerFactory() {
        final var config = new HashMap<String, Object>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);

        return new DefaultKafkaProducerFactory<>(config, new StringSerializer(), new JacksonJsonSerializer<>());
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, SendPublicMessageRequest> sendPublicMessageRequestConsumerFactory(
            KafkaTemplate<String, Object> orderKafkaTemplate
    ) {
        final var config = new HashMap<String, Object>();
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "notifications-group");
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        final var factory = new ConcurrentKafkaListenerContainerFactory<String, SendPublicMessageRequest>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new SendPublicMessageRequestDeserializer()));
        // @SendTo needs a reply template
        factory.setReplyTemplate(orderKafkaTemplate);

        return factory;
    }

    /**
     * The factory of listeners that name none, the class-level ones among them.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory,
            KafkaTemplate<String, Object> orderKafkaTemplate
    ) {
        final var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        factory.setConsumerFactory(consumerFactory);
        factory.setReplyTemplate(orderKafkaTemplate);

        return factory;
    }

    @Bean
    public KafkaTemplate<String, SendPublicMessageRequest> sendPublicMessageRequestKafkaTemplate(
            ProducerFactory<String, SendPublicMessageRequest> sendPublicMessageRequestProducerFactory
    ) {
        return new KafkaTemplate<>(sendPublicMessageRequestProducerFactory);
    }

    /**
     * Two partitions for the topics that are read or written by partition number, and a topic that the
     * {@code messages.\\d\\d+} pattern matches, there from the start so that it is subscribed at once.
     */
    @Bean
    public KafkaAdmin.NewTopics partitionedTopics() {
        return new KafkaAdmin.NewTopics(
                new NewTopic("notifications.topic-key-message-2", 2, (short) 1),
                new NewTopic("notifications.topic-key-message-3", 2, (short) 1),
                new NewTopic("notifications.messages.6", 2, (short) 1),
                new NewTopic("notifications.messages.7", 2, (short) 1),
                new NewTopic("notifications.messages.8", 2, (short) 1),
                new NewTopic("notifications.messages.10", 1, (short) 1)
        );
    }

}
