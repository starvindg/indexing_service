package com.example.indexing.order;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;

@Repository
public class OrderRepository {

    /*
     * Upsert keyed on order_id. A newer event for the same order (e.g. a status change) updates the
     * row; an older or replayed one (Kafka is at-least-once) is ignored thanks to the event_time check.
     */
    private static final String UPSERT = """
            INSERT INTO orders (
                order_id, status, product_id, product_name, product_category, quantity, unit_price, amount, currency,
                purchase_date, event_time, customer_id, customer_name, customer_email, customer_phone,
                address_line1, address_line2, city, region, postal_code, country,
                payment_method, sales_channel)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (order_id) DO UPDATE SET
                status = EXCLUDED.status,
                product_id = EXCLUDED.product_id,
                product_name = EXCLUDED.product_name,
                product_category = EXCLUDED.product_category,
                quantity = EXCLUDED.quantity,
                unit_price = EXCLUDED.unit_price,
                amount = EXCLUDED.amount,
                currency = EXCLUDED.currency,
                purchase_date = EXCLUDED.purchase_date,
                event_time = EXCLUDED.event_time,
                customer_id = EXCLUDED.customer_id,
                customer_name = EXCLUDED.customer_name,
                customer_email = EXCLUDED.customer_email,
                customer_phone = EXCLUDED.customer_phone,
                address_line1 = EXCLUDED.address_line1,
                address_line2 = EXCLUDED.address_line2,
                city = EXCLUDED.city,
                region = EXCLUDED.region,
                postal_code = EXCLUDED.postal_code,
                country = EXCLUDED.country,
                payment_method = EXCLUDED.payment_method,
                sales_channel = EXCLUDED.sales_channel,
                updated_at = now()
            WHERE orders.event_time <= EXCLUDED.event_time
            """;

    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns true if the row was inserted or updated, false if the event was older than what is stored. */
    public boolean upsert(Order o) {
        Order.Address a = o.shippingAddress();
        return jdbc.update(UPSERT,
                o.orderId(), o.status(), o.productId(), o.productName(), o.productCategory(), o.quantity(),
                o.unitPrice(), o.amount(), o.currency(),
                Timestamp.from(o.purchaseDate()), Timestamp.from(o.eventTime()),
                o.customerId(), o.customerName(), o.customerEmail(), o.customerPhone(),
                a.line1(), a.line2(), a.city(), a.region(), a.postalCode(), a.country(),
                o.paymentMethod(), o.salesChannel()) > 0;
    }
}
