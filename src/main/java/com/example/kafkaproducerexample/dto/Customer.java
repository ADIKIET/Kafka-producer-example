package com.example.kafkaproducerexample.dto;

import lombok.AllArgsConstructor;
import lombok.Data;

@AllArgsConstructor
@Data
public class Customer {
    private String id;
    private String name;
    private String email;
    private String phone;

}