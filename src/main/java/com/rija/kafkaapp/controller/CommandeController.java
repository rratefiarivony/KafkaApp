package com.rija.kafkaapp.controller;

import com.rija.kafkaapp.dto.CommandeDto;
import com.rija.kafkaapp.service.CommandeProducer;
import com.rija.kafkaapp.model.Commande;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/commandes")
public class CommandeController {

    @Autowired
    private CommandeProducer producer;

    @PostMapping
    public ResponseEntity<String> envoyerCommande(@RequestBody CommandeDto dto) {
        if (dto.prix() <= 0) {
            return ResponseEntity.badRequest().body("Quantité et prix doivent être > 0");
        }

        double total = dto.quantite() * dto.prix();

        Commande commande = Commande.newBuilder()
                .setIdCommande(dto.idCommande())
                .setIdClient(dto.idClient())
                .setArticle(dto.article())
                .setQuantite(dto.quantite())
                .setPrix(dto.prix())
                .setTotal(total)
                .build();

        producer.send(commande);
        return ResponseEntity.ok("Commande envoyée avec succès !");
    }
}