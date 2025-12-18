package com.rija.kafkaapp.service;

import com.rija.kafkaapp.model.Commande;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class CommandeProducer {
    @Autowired
    private KafkaTemplate<String, Commande> commandeKafkaTemplate;

    @Value("${topics.commandes}")
    private String topic;

    public void send(Commande commande) {
        commandeKafkaTemplate.send(topic, commande.getIdCommande().toString(), commande);
    }
}