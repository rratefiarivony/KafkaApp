package com.rija.kafkaapp;

import org.springframework.boot.SpringApplication;

public class TestKafkaAppApplication {

    public static void main(String[] args) {
        SpringApplication.from(KafkaAppApplication::main).run(args);
    }

}
