package com.example.indexing.order;

import com.example.indexing.consumer.InvalidPayloadException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;

/**
 * Business logic: turns a decoded order event into an {@link Order}, validating it on the way.
 * An event that fails validation can never succeed, so it goes straight to the dead-letter topic.
 *
 * <p>Expected event shape (JSON, or Avro with the same field names; see src/main/resources/avro/order-event.avsc):
 * <pre>
 * { "orderId", "status", "purchaseDate", "eventTime",
 *   "product":  { "id", "name", "category" },
 *   "quantity", "unitPrice", "amount", "currency",
 *   "customer": { "id", "name", "email", "phone",
 *                 "address": { "line1", "line2", "city", "region", "postalCode", "country" } },
 *   "paymentMethod", "salesChannel" }
 * </pre>
 * GUESS: required fields are orderId, product.id, product.name, purchaseDate, customer.name,
 * customer.address.line1, and amount (or unitPrice, from which amount = unitPrice x quantity).
 */
@Component
public class OrderEventParser {

    public Order parse(JsonNode event, Order.Source source) {
        if (event == null || !event.isObject()) {
            throw new InvalidPayloadException("Order event is not an object at " + describe(source), null);
        }
        List<String> missing = new ArrayList<>();
        JsonNode product = event.path("product");
        JsonNode customer = event.path("customer");
        JsonNode address = customer.path("address");

        String orderId = required(event, "orderId", "orderId", missing);
        String productId = required(product, "id", "product.id", missing);
        String productName = required(product, "name", "product.name", missing);
        String customerName = required(customer, "name", "customer.name", missing);
        String line1 = required(address, "line1", "customer.address.line1", missing);
        String purchaseDateText = required(event, "purchaseDate", "purchaseDate", missing);

        int quantity = event.path("quantity").isNumber() ? event.path("quantity").asInt() : 1;
        BigDecimal unitPrice = decimal(event, "unitPrice", source);
        BigDecimal amount = decimal(event, "amount", source);
        if (amount == null && unitPrice != null) {
            amount = unitPrice.multiply(BigDecimal.valueOf(quantity));
        }
        if (amount == null) {
            missing.add("amount");
        }
        if (!missing.isEmpty()) {
            throw new InvalidPayloadException("Order event at " + describe(source) + " is missing " + missing, null);
        }
        if (quantity < 1) {
            throw new InvalidPayloadException("Order " + orderId + " has quantity " + quantity, null);
        }
        if (amount.signum() < 0) {
            throw new InvalidPayloadException("Order " + orderId + " has a negative amount", null);
        }

        Instant purchaseDate = instant(purchaseDateText, "purchaseDate", source);
        String eventTimeText = optional(event, "eventTime");
        Instant eventTime = eventTimeText == null ? purchaseDate : instant(eventTimeText, "eventTime", source);
        String currency = optional(event, "currency");

        return new Order(
                orderId,
                defaultIfNull(optional(event, "status"), "PLACED"),
                productId,
                productName,
                optional(product, "category"),
                quantity,
                scale(unitPrice),
                scale(amount),
                currency == null ? null : currency.toUpperCase(),
                purchaseDate,
                eventTime,
                optional(customer, "id"),
                customerName,
                optional(customer, "email"),
                optional(customer, "phone"),
                new Order.Address(line1,
                        optional(address, "line2"),
                        optional(address, "city"),
                        optional(address, "region"),
                        optional(address, "postalCode"),
                        optional(address, "country")),
                optional(event, "paymentMethod"),
                optional(event, "salesChannel"),
                source);
    }

    private static String required(JsonNode node, String field, String path, List<String> missing) {
        String value = optional(node, field);
        if (value == null) {
            missing.add(path);
        }
        return value;
    }

    private static String optional(JsonNode node, String field) {
        JsonNode v = node.path(field);
        if (v.isMissingNode() || v.isNull()) {
            return null;
        }
        String text = v.asString().trim();
        return text.isEmpty() ? null : text;
    }

    private static BigDecimal decimal(JsonNode node, String field, Order.Source source) {
        JsonNode v = node.path(field);
        if (v.isMissingNode() || v.isNull()) {
            return null;
        }
        if (v.isNumber()) {
            return v.decimalValue();
        }
        try {
            return new BigDecimal(v.asString().trim());
        } catch (NumberFormatException e) {
            throw new InvalidPayloadException(field + " is not a number at " + describe(source), e);
        }
    }

    private static Instant instant(String text, String field, Order.Source source) {
        try {
            return Instant.parse(text);
        } catch (DateTimeParseException e) {
            throw new InvalidPayloadException(field + " is not an ISO-8601 instant at " + describe(source), e);
        }
    }

    private static BigDecimal scale(BigDecimal d) {
        return d == null ? null : d.setScale(2, RoundingMode.HALF_UP);
    }

    private static String defaultIfNull(String s, String dflt) {
        return s == null ? dflt : s;
    }

    private static String describe(Order.Source s) {
        return s.topic() + "-" + s.partition() + "@" + s.offset();
    }
}
