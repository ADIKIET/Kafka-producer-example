package com.example.kafkaproducerexample;

import com.example.kafkaproducerexample.dto.Customer;
import com.example.kafkaproducerexample.service.KafkaMessagePublisher;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;

import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class KafkaProducerExampleApplicationTests {

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.2");

    @DynamicPropertySource
    public static void initKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private KafkaMessagePublisher kafkaMessagePublisher;

    @Test
    public void testSendEventsToCustomerTopic() {

        kafkaMessagePublisher.sendEventsToCustomerTopic(new Customer("123", "test user", "test@gmail.com", "456789"));
        await().pollInterval(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            // Add assertions to verify that the message was sent successfully
        });

    }

    @Test
    void contextLoads() {
    }


}
