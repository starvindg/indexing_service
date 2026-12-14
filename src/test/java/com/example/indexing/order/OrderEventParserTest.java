package com.example.indexing.order;

import com.example.indexing.consumer.InvalidPayloadException;
import com.example.indexing.testdata.MockData;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderEventParserTest {

    private final JsonMapper json = JsonMapper.builder().build();
    private final OrderEventParser parser = new OrderEventParser();
    private final Order.Source source = new Order.Source("orders.web.json", 0, 7);

    private Order parse(String file) {
        return parser.parse(json.readTree(MockData.json(file)), source);
    }

    @Test
    void parsesEveryFieldOfAFullOrder() {
        Order o = parse("order-valid-full.json");

        assertThat(o.orderId()).isEqualTo("ORD-1001");
        assertThat(o.status()).isEqualTo("PLACED");
        assertThat(o.productId()).isEqualTo("SKU-4411");
        assertThat(o.productName()).isEqualTo("Trail Running Shoes");
        assertThat(o.productCategory()).isEqualTo("Footwear");
        assertThat(o.quantity()).isEqualTo(2);
        assertThat(o.unitPrice()).isEqualByComparingTo("89.99");
        assertThat(o.amount()).isEqualByComparingTo("179.98");
        assertThat(o.currency()).isEqualTo("GBP");
        assertThat(o.purchaseDate()).isEqualTo(Instant.parse("2026-12-01T10:15:30Z"));
        assertThat(o.eventTime()).isEqualTo(Instant.parse("2026-12-01T10:15:31Z"));
        assertThat(o.customerName()).isEqualTo("Alex Morgan");
        assertThat(o.customerEmail()).isEqualTo("alex.morgan@example.com");
        assertThat(o.shippingAddress()).isEqualTo(
                new Order.Address("12 Harbour Street", "Flat 3", "Bristol", "Avon", "BS1 4AA", "GB"));
        assertThat(o.paymentMethod()).isEqualTo("CARD");
        assertThat(o.salesChannel()).isEqualTo("WEB");
        assertThat(o.source()).isEqualTo(source);
    }

    @Test
    void fillsDefaultsAndWorksOutAmountForAMinimalOrder() {
        Order o = parse("order-valid-minimal.json");

        assertThat(o.status()).isEqualTo("PLACED");
        assertThat(o.amount()).isEqualTo(new BigDecimal("37.50"));   // 12.50 x 3
        assertThat(o.eventTime()).isEqualTo(o.purchaseDate());
        assertThat(o.shippingAddress().city()).isNull();
    }

    @Test
    void listsEveryMissingRequiredField() {
        assertThatThrownBy(() -> parse("order-missing-fields.json"))
                .isInstanceOf(InvalidPayloadException.class)
                .hasMessageContaining("product.name")
                .hasMessageContaining("customer.address.line1")
                .hasMessageContaining("amount");
    }

    @Test
    void rejectsADateThatIsNotIso8601() {
        assertThatThrownBy(() -> parse("order-bad-date.json"))
                .isInstanceOf(InvalidPayloadException.class)
                .hasMessageContaining("purchaseDate");
    }
}
