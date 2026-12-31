package ca.litv.kafkademo.consumer;

import ca.litv.kafkademo.config.KafkaTopicConfig;
import ca.litv.kafkademo.model.OrderPlacedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Service
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    public record ReceivedOrder(OrderPlacedEvent event, int partition, long offset) {
    }

    private final List<ReceivedOrder> receivedRecords = new CopyOnWriteArrayList<>();

    @KafkaListener(
            topics = KafkaTopicConfig.TOPIC_ORDERS,
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void handleOrderPlaced(
            OrderPlacedEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        log.info(
                "Received order event orderId={} customerId={} item={} amount={} partition={} offset={}",
                event.orderId(),
                event.customerId(),
                event.item(),
                event.amount(),
                partition,
                offset
        );
        receivedRecords.add(new ReceivedOrder(event, partition, offset));
    }

    public List<ReceivedOrder> getReceivedRecords() {
        return List.copyOf(receivedRecords);
    }

    public void clear() {
        receivedRecords.clear();
    }
}
