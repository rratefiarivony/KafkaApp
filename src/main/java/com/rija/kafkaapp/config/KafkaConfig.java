package com.rija.kafkaapp.config;

import com.rija.kafkaapp.model.Commande;
import com.rija.kafkaapp.supplychain.AssemblyEvent;
import com.rija.kafkaapp.supplychain.PartEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.StreamsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;
import java.util.Properties;

@Configuration
public class KafkaConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.schema-registry-url}")
    private String schemaRegistryUrl;

    @Bean
    public Properties kafkaStreamsProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "supplychain-streams");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        return props;
    }

    @Bean
    public Serde<PartEvent> partEventSerde() {
        SpecificAvroSerde<PartEvent> serde = new SpecificAvroSerde<>();
        serde.configure(Map.of("schema.registry.url", schemaRegistryUrl), false);
        return serde;
    }

    @Bean
    public Serde<AssemblyEvent> assemblyEventSerde() {
        SpecificAvroSerde<AssemblyEvent> serde = new SpecificAvroSerde<>();
        serde.configure(Map.of("schema.registry.url", schemaRegistryUrl), false);
        return serde;
    }

    @Bean
    public DeadLetterPublishingRecoverer recoverer(KafkaTemplate<String, Commande> template) {
        return new DeadLetterPublishingRecoverer(template,
                (r, e) -> new TopicPartition("commandes-dlt", r.partition()));
    }

    @Bean(name = "stringKafkaTemplate")
    public KafkaTemplate<String, String> stringKafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean(name = "commandeKafkaTemplate")
    public KafkaTemplate<String, Commande> commandeKafkaTemplate(ProducerFactory<String, Commande> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Commande> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(2000L, 2L)); //3 tentatives en cas d'erreur: 1 initial + 2 essais. Chaque tentative espacée de 2000ms = 2s

        handler.setRetryListeners((record, ex, deliveryAttempt) -> {
            log.error("Erreur capturée : tentative {}, message={}, exception={}",
                    deliveryAttempt, record.value(), ex.getMessage());
        });

        return handler;
    }
}