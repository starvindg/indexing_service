package com.example.indexing.order;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * An order as stored in Aurora and published to the output topic.
 * Built from an order event by {@link OrderEventParser}, whatever the topic's wire format.
 */
public record Order(
        String orderId,
        String status,
        String productId,
        String productName,
        String productCategory,
        int quantity,
        BigDecimal unitPrice,
        BigDecimal amount,
        String currency,
        Instant purchaseDate,
        Instant eventTime,
        String customerId,
        String customerName,
        String customerEmail,
        String customerPhone,
        Address shippingAddress,
        String paymentMethod,
        String salesChannel,
        Source source) {

    public record Address(String line1, String line2, String city, String region, String postalCode, String country) {
    }

    /** Where the event was read from, for tracing a row back to its Kafka message. */
    public record Source(String topic, int partition, long offset) {
    }
}
