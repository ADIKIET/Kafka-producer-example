package com.example.kafkaproducerexample;

import com.example.kafkaproducerexample.dto.Customer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
class KafkaProducerExampleApplicationTests {

    @Test
    void contextLoads() {
    }

    @Test
    void customerCanBeSerializedToJson() {
        Customer customer = new Customer();
        customer.setId("123");
        customer.setName("Ada");
        customer.setEmail("ada@example.com");
        customer.setPhone("555-0100");

        String json = JsonMapper.builder().build().writeValueAsString(customer);

        assertTrue(json.contains("\"id\":\"123\""));
        assertTrue(json.contains("\"name\":\"Ada\""));
        assertTrue(json.contains("\"email\":\"ada@example.com\""));
        assertTrue(json.contains("\"phone\":\"555-0100\""));
    }

}
