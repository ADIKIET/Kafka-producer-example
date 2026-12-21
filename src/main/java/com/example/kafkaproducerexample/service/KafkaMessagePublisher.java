package com.example.kafkaproducerexample.service;

import com.example.kafkaproducerexample.dto.Customer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessagePublisher.class);

    @Autowired
    KafkaTemplate<String, Object> template;

    //Topic: test-topic-2 have just one partition, so all the messages will be sent to the same partition.
    public void sendMessageToTopic(String message) {
        CompletableFuture<SendResult<String, Object>> future = template.send("test-topic-2", message);
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Sent message=[" + message + "] " + "with partion=" + result.getRecordMetadata().partition() + " with offset=[" + result.getRecordMetadata().offset() + "]" );
            } else {
                System.out.println("Unable to send message=[" +
                        message + "] due to : " + ex.getMessage());
            }
        });
    }

    //Topic: test-topic-1 having 3 partitions, so messages will be sent to different partitions.
    public void sendBulkMessageToTopic(String message) {
        CompletableFuture<SendResult<String, Object>> future = template.send("test-topic-1", message);
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Sent message=[" + message + "] " + "with partion=" + result.getRecordMetadata().partition() + " with offset=[" + result.getRecordMetadata().offset() + "]" );
            } else {
                System.out.println("Unable to send message=[" +
                        message + "] due to : " + ex.getMessage());
            }
        });
    }

    //Topic: test-topic-4 having 3 partitions push messages to only one partition here partition-2 with key=null.
    public void sendBulkMessageToTopicWithGivenPartitionNo(String message) {
        CompletableFuture<SendResult<String, Object>> future = template.send("test-topic-4", 2, null, message);
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Sent message=[" + message + "] " + "with partion=" + result.getRecordMetadata().partition() + " with offset=[" + result.getRecordMetadata().offset() + "]" );
            } else {
                System.out.println("Unable to send message=[" +
                        message + "] due to : " + ex.getMessage());
            }
        });
    }

    //Send Custom object to topic, here we are sending Customer object to "customer-topic" topic.
    public void sendEventsToCustomerTopic(Customer customer) {
        try {
            CompletableFuture<SendResult<String, Object>> future = template.send("customer-topic", customer);
            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    System.out.println("Sent message=[" + customer.toString() + "] " + "with partion=" + result.getRecordMetadata().partition() + " with offset=[" + result.getRecordMetadata().offset() + "]");
                } else {
                    System.out.println("Unable to send message=[" +
                            customer.toString() + "] due to : " + ex.getMessage());
                }
            });
        } catch (Exception ex) {
            log.error("Failed to publish customer event to Kafka", ex);
            throw new IllegalStateException("Failed to publish customer event to Kafka", ex);
        }
    }


}
