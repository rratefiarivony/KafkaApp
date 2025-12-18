package com.rija.kafkaapp.dto;

public record CommandeDto(
        String idCommande,
        String idClient,
        String article,
        int quantite,
        double prix
) {}

