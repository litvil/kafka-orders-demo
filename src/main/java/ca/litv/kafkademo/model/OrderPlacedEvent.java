package ca.litv.kafkademo.model;

import java.math.BigDecimal;

public record OrderPlacedEvent(
        String orderId,
        String customerId,
        String item,
        BigDecimal amount
) {
}
