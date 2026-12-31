package ca.litv.kafkademo.producer;

import ca.litv.kafkademo.config.KafkaTopicConfig;
import ca.litv.kafkademo.model.OrderPlacedEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderPlacedEvent> kafkaTemplate;

    public OrderEventProducer(KafkaTemplate<String, OrderPlacedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, OrderPlacedEvent>> publish(OrderPlacedEvent event) {
        return kafkaTemplate.send(KafkaTopicConfig.TOPIC_ORDERS, event.customerId(), event);
    }
}
