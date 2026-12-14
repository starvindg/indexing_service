-- One row per order. Columns follow the order event; see OrderEventParser for the event shape.
CREATE TABLE IF NOT EXISTS orders (
    order_id          VARCHAR(64)    PRIMARY KEY,
    status            VARCHAR(32)    NOT NULL DEFAULT 'PLACED',

    product_id        VARCHAR(64)    NOT NULL,
    product_name      VARCHAR(255)   NOT NULL,
    product_category  VARCHAR(128),
    quantity          INTEGER        NOT NULL DEFAULT 1 CHECK (quantity > 0),
    unit_price        NUMERIC(12, 2),
    amount            NUMERIC(14, 2) NOT NULL CHECK (amount >= 0),
    currency          CHAR(3),

    purchase_date     TIMESTAMPTZ    NOT NULL,
    event_time        TIMESTAMPTZ    NOT NULL,   -- when the event was produced; newer events win

    customer_id       VARCHAR(64),
    customer_name     VARCHAR(255)   NOT NULL,
    customer_email    VARCHAR(320),
    customer_phone    VARCHAR(32),

    address_line1     VARCHAR(255)   NOT NULL,
    address_line2     VARCHAR(255),
    city              VARCHAR(128),
    region            VARCHAR(128),
    postal_code       VARCHAR(32),
    country           VARCHAR(64),

    payment_method    VARCHAR(32),
    sales_channel     VARCHAR(32),

    source_topic      VARCHAR(249)   NOT NULL,
    source_partition  INTEGER        NOT NULL,
    source_offset     BIGINT         NOT NULL,

    created_at        TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_orders_customer_id   ON orders (customer_id);
CREATE INDEX IF NOT EXISTS ix_orders_product_id    ON orders (product_id);
CREATE INDEX IF NOT EXISTS ix_orders_purchase_date ON orders (purchase_date);
