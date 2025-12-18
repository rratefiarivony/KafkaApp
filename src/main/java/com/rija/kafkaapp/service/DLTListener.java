package com.rija.kafkaapp.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class DLTListener {
    private static final Logger log = LoggerFactory.getLogger(DLTListener.class);

    @KafkaListener(topics = "${topics.dlt}", groupId = "dlt-monitor")
    public void handleDlt(ConsumerRecord<String, Object> record) {
        log.error("Message échoué : {}", record.value());
        // Tu peux alerter, stocker, ou retraiter
    }
}
