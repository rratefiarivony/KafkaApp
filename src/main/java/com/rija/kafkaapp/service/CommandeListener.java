package com.rija.kafkaapp.service;

import com.rija.kafkaapp.model.Commande;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class CommandeListener {
    private static final Logger log = LoggerFactory.getLogger(CommandeListener.class);

    private final KafkaTemplate<String, String> stringKafkaTemplate;

    public CommandeListener(KafkaTemplate<String, String> stringKafkaTemplate) {
        this.stringKafkaTemplate = stringKafkaTemplate;
    }

    @KafkaListener(topics = "${topics.commandes}", groupId = "commandes-group")
    public void consume(Commande commande) {
        if (commande.getQuantite() <= 0) {
            throw new IllegalArgumentException("Quantité invalide");
        }
        // Traitement métier...
        try {
            stringKafkaTemplate.send("commandes.ack", commande.getIdCommande().toString(), "Traitement OK");
        } catch (Exception e) {
            log.error("Error while sending commande to kafka", e);
        }
    }
}
