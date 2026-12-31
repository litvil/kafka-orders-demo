package ca.litv.kafkademo.web;

import ca.litv.kafkademo.model.OrderPlacedEvent;
import ca.litv.kafkademo.producer.OrderEventProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderEventProducer producer;

    public OrderController(OrderEventProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public ResponseEntity<OrderPlacedEvent> placeOrder(@RequestBody OrderPlacedEvent request) {
        if (request == null
                || isBlank(request.customerId())
                || isBlank(request.item())
                || request.amount() == null
                || request.amount().compareTo(BigDecimal.ZERO) <= 0) {
            return ResponseEntity.badRequest().build();
        }

        String orderId = isBlank(request.orderId())
                ? UUID.randomUUID().toString()
                : request.orderId();

        OrderPlacedEvent order = new OrderPlacedEvent(
                orderId,
                request.customerId(),
                request.item(),
                request.amount()
        );
        producer.publish(order);
        return ResponseEntity.accepted().body(order);
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
