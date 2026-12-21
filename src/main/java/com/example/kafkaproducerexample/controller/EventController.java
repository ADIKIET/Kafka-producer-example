package com.example.kafkaproducerexample.controller;


import com.example.kafkaproducerexample.dto.Customer;
import com.example.kafkaproducerexample.service.KafkaMessagePublisher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer-app")
public class EventController {

    @Autowired
    private KafkaMessagePublisher publisher;

    @GetMapping("/publish/{message}")
    public ResponseEntity<?> publishMessage(@PathVariable String message) {
        try {
            publisher.sendMessageToTopic(message);
            return ResponseEntity.ok("Message published successfully");
        } catch (Exception exception) {
            return ResponseEntity.
                    status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .build();
        }
    }

    @GetMapping("/publish/bulk/{message}")
    public ResponseEntity<?> publishBulkMessage(@PathVariable String message) {
        try {
            for(int i=1; i<=10000; i++) {
                publisher.sendBulkMessageToTopic(message + " " + i);
            }
            return ResponseEntity.ok("Message published successfully");
        } catch (Exception exception) {
            return ResponseEntity.
                    status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .build();
        }
    }

    //Publish bulk messages to topic: test-topic-1 on partition-2 only.
    @GetMapping("/publish/bulk/given-partition/{message}")
    public ResponseEntity<?> publishBulkMessageToGivenPartition(@PathVariable String message) {
        try {
            for(int i=1; i<=100; i++) {
                publisher.sendBulkMessageToTopicWithGivenPartitionNo(message + " " + i);
            }
            return ResponseEntity.ok("Message published successfully");
        } catch (Exception exception) {
            return ResponseEntity.
                    status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .build();
        }
    }

    @PostMapping("/publish/customer")
    public void publishCustomer(@RequestBody Customer customer) {
        publisher.sendEventsToCustomerTopic(customer);
    }
}