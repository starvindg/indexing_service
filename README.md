# indexing-service

A Spring Boot service that consumes **order events** from several Kafka topics on AWS MSK. Each topic can carry
JSON or Avro. The service checks each event, upserts it into an `orders` table in **Aurora PostgreSQL**, and
publishes the stored order to an **output topic**. Throttling protects Aurora during traffic spikes. Failed
messages go to a **dead-letter topic** (DLQ), and an HTTP endpoint reprocesses them on demand.

```
input topics (JSON or Avro, set per topic)
   │  consumer throttle
   ▼
decode ─► parse + validate order ─► upsert into `orders` ─► publish to output topic
                │                     database throttle        publisher throttle
                │                     + retry policy           + retry policy
                ▼
      dead-letter topic  ◄── poison messages at once, transient failures after retries
                │
      POST /admin/dlq/replay   (manual only, never automatic)
```

Stack: Java 21, Spring Boot 4.2, Spring Kafka, JdbcTemplate + Flyway, Bucket4j (throttling),
Apache Avro + AWS Glue Schema Registry serde, Maven.

---

## Configuration reference

Everything is in `src/main/resources/application.yml`. Every value can be overridden with the environment
variable shown in its `${...}`. Values marked `GUESS` are placeholders (see [Known guesses](#known-guesses)).

### Kafka connection (`spring.kafka`)
| Setting | Env var | Default |
|---|---|---|
| Brokers | `KAFKA_BOOTSTRAP_SERVERS` | placeholder MSK IAM brokers (port 9098) |
| Security protocol | `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` |
| SASL mechanism / JAAS / callback | `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_JAAS_CONFIG`, `KAFKA_SASL_CALLBACK_HANDLER` | MSK IAM |
| Consumer group | `KAFKA_CONSUMER_GROUP_ID` | `indexing-service` |
| Start position for a new group | `KAFKA_AUTO_OFFSET_RESET` | `earliest` |
| Records per poll | `KAFKA_MAX_POLL_RECORDS` | `100` |
| Listener threads | `KAFKA_LISTENER_CONCURRENCY` | `3` |

With IAM auth, the service's IAM role needs `kafka-cluster:Connect`, `DescribeTopic`, `ReadData`, `WriteData`,
`DescribeGroup` and `AlterGroup`.

### Input topics and formats (`app.kafka.input-topics`)
Each entry is one topic. `format` says how its messages are encoded:

| `format` | Meaning |
|---|---|
| `JSON` | UTF-8 JSON text |
| `AVRO` | Avro binary. `avro-schema-source` says where the schema comes from |

| `avro-schema-source` | Meaning |
|---|---|
| `GLUE_SCHEMA_REGISTRY` (default) | Messages written by the AWS Glue Schema Registry serializer |
| `SCHEMA_FILE` | Plain Avro binary, read with the schema at `app.kafka.avro.schema-file` |

```yaml
app:
  kafka:
    input-topics:
      - name: orders.web.json
        format: JSON
      - name: orders.store.avro
        format: AVRO
        avro-schema-source: GLUE_SCHEMA_REGISTRY
    avro:
      glue-region: eu-west-1            # GLUE_REGION
      glue-registry-name: orders-registry   # GLUE_REGISTRY_NAME
      schema-file: classpath:avro/order-event.avsc   # AVRO_SCHEMA_FILE
```
Override list entries with `INPUT_TOPICS_<n>_NAME`, `INPUT_TOPICS_<n>_FORMAT` and
`INPUT_TOPICS_<n>_AVRO_SCHEMA_SOURCE`, or replace the list in a profile file. To add a topic, add an entry.

### Output and dead-letter topics
| Setting | Env var | Default |
|---|---|---|
| `app.kafka.output-topic` | `OUTPUT_TOPIC` | `orders.indexed` |
| `app.kafka.publish-timeout-ms` | `KAFKA_PUBLISH_TIMEOUT_MS` | `10000` |
| `app.kafka.dead-letter.topic` | `DLQ_TOPIC` | `orders.indexing.dlq` |
| `app.kafka.dead-letter.publish-timeout-ms` | `DLQ_PUBLISH_TIMEOUT_MS` | `10000` |

### Throttling (`app.throttle`)
There are three independent token buckets per instance. Before a record is processed, it takes one permit
from each bucket.

| Bucket | Limits | Env vars (`<X>` = `CONSUMER`, `DATABASE`, `PUBLISHER`) |
|---|---|---|
| `consumer` | records taken off the input topics | `THROTTLE_<X>_ENABLED` |
| `database` | writes to Aurora | `THROTTLE_<X>_PER_SECOND` (steady rate) |
| `publisher` | sends to the output topic | `THROTTLE_<X>_BURST` (short burst size), `THROTTLE_<X>_MAX_BLOCK_MS` |

Defaults: consumer 500/s, database 200/s, publisher 500/s, with each burst the same as its rate and a
maximum wait of 1000 ms.

When a bucket stays empty for longer than `max-block-ms`, the records already processed are committed. The
rest of the batch goes back to Kafka (`nack`) and is redelivered after the estimated wait. **Nothing is
dropped.** During a spike the backlog waits in Kafka instead of hitting Aurora. The total rate is the
per-instance rate multiplied by the number of instances. At startup the service logs a warning if a throttled
batch could exceed `max.poll.interval.ms`.

### Retries (`app.retry`)
Database writes and publishes each have their own policy. Only transient errors are retried.

| Setting | Default | Notes |
|---|---|---|
| `strategy` | `FIXED` | `FIXED`, `EXPONENTIAL`, `EXPONENTIAL_JITTER` |
| `max-attempts` | `3` | counts the first try |
| `initial-interval-ms` | `2000` | wait after the first failure |
| `increment-ms` | `2000` | `FIXED`: added to the wait after each failure, giving waits of 2s then 4s. Use 0 for a constant wait |
| `multiplier` | `2.0` | `EXPONENTIAL*` |
| `max-interval-ms` | `30000` | `EXPONENTIAL*` cap |
| `jitter-ms` | `500` | `EXPONENTIAL_JITTER`; Spring scales the jitter by the multiplier |

Env vars: `RETRY_DATABASE_*` and `RETRY_PUBLISHER_*`, for example `RETRY_DATABASE_STRATEGY` and
`RETRY_PUBLISHER_MAX_ATTEMPTS`.

### Dead-letter behaviour
| Failure | Examples | What happens |
|---|---|---|
| Poison | invalid JSON or Avro, order fails validation, DB constraint violation | Sent to the DLQ at once, with no retries |
| Transient | Aurora unavailable, publish timeout | Retried under the policy above, then sent to the DLQ |
| Throttled | a bucket is empty | Not a failure: the record is paused and redelivered |

DLQ records keep the original key and value bytes, for both JSON and Avro. They carry these headers:
- `kafka_dlt-original-topic`, `-partition`, `-offset`, `-timestamp`
- `kafka_dlt-exception-fqcn`, `-message`, `-stacktrace`
- `dlq-reason` (`POISON` or `RETRIES_EXHAUSTED`), `dlq-service`, `dlq-failed-at`, `dlq-replay-count`

The input offset is committed only after the DLQ publish is acknowledged.

### Database (`spring.datasource`)
| Env var | Default |
|---|---|
| `DB_HOST` | placeholder Aurora cluster (writer) endpoint |
| `DB_PORT`, `DB_NAME` | `5432`, `indexing` |
| `DB_USERNAME`, `DB_PASSWORD` | `indexing_service`, *(empty: inject from Secrets Manager)* |
| `DB_SSL_MODE` | `require` |
| `DB_POOL_SIZE` | `5` (keep it at or above the listener concurrency) |
| `DB_MIGRATIONS_ENABLED` | `true` (Flyway runs `db/migration` at startup) |

---

## Order events
The expected shape is the same for JSON and Avro (`src/main/resources/avro/order-event.avsc`):
```json
{ "orderId": "ORD-1001", "status": "PLACED",
  "purchaseDate": "2026-12-01T10:15:30Z", "eventTime": "2026-12-01T10:15:31Z",
  "product": { "id": "SKU-4411", "name": "Trail Running Shoes", "category": "Footwear" },
  "quantity": 2, "unitPrice": 89.99, "amount": 179.98, "currency": "GBP",
  "customer": { "id": "CUST-501", "name": "Alex Morgan", "email": "...", "phone": "...",
                "address": { "line1": "...", "line2": "...", "city": "...", "region": "...",
                             "postalCode": "...", "country": "GB" } },
  "paymentMethod": "CARD", "salesChannel": "WEB" }
```
- **Required:** `orderId`, `product.id`, `product.name`, `purchaseDate`, `customer.name`,
  `customer.address.line1`, and either `amount` or `unitPrice` (amount = unitPrice × quantity).
- **Defaults:** `quantity` 1, `status` `PLACED`, `eventTime` = `purchaseDate`.

The table is created by `src/main/resources/db/migration/V1__create_orders.sql`. The upsert is keyed on
`order_id`, and a row is only replaced by an event with an equal or later `event_time`. This makes duplicates,
replays and out-of-order events safe. The output topic receives the stored order as JSON, keyed by
`orderId`.

---

## Manual DLQ replay
```bash
curl -X POST "http://localhost:8080/admin/dlq/replay?maxRecords=100"
```
```json
{ "read": 3, "reprocessed": 2, "failedAgain": 1, "failures": [ { "originalTopic": "...", "error": "..." } ] }
```
- Reads the DLQ with its own consumer group (`DLQ_REPLAY_GROUP_ID`, default `indexing-service-dlq-replay`).
- Decodes each record using the format of the topic it originally came from, then runs it through the same
  pipeline, throttles and retries as live traffic.
- Records that fail again are put back on the DLQ with `dlq-replay-count` increased by 1.
- Offsets are committed one record at a time.
- `maxRecords` defaults to 500, with a maximum of 5000. The run stops when it reaches `maxRecords` or when
  the DLQ has been idle for 5s.
- Only one replay runs at a time per instance. A second request gets 409.
- Turn the endpoint off with `DLQ_REPLAY_ENABLED=false`.
- **There is no authentication yet.** Protect it before production.

Health and metrics are served at `/actuator/health`, `/actuator/metrics` and `/actuator/prometheus`.

---

## Build and test
```bash
mvn verify        # unit tests (surefire) + *IT integration tests (failsafe, embedded Kafka)
mvn test          # unit tests only
```
- The unit tests cover order parsing, JSON and Avro decoding, the throttles, the retry policies and the
  listener's backpressure.
- `OrderPipelineIT` runs the whole flow on an embedded Kafka broker. It covers JSON and Avro inputs,
  dead-lettering and manual replay. The database is a mock in this test.
- Mock JSON and Avro orders are in `src/test/resources/mock-data` (see its README). Regenerate the Avro
  files after changing the JSON or the schema:
  ```bash
  mvn test-compile exec:java -Dexec.classpathScope=test \
      -Dexec.mainClass=com.example.indexing.testdata.MockAvroDataGenerator
  ```

## Run locally
```bash
docker compose up -d                                   # Kafka on :9092, Postgres on :5432
mvn spring-boot:run -Dspring-boot.run.profiles=local
```
The `local` profile uses plain Kafka (no IAM or TLS) and the local Postgres. Its Avro topic uses
`SCHEMA_FILE`, so no Glue registry is needed. To send a test order:
```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic orders.web.json \
  < <(tr -d '\n' < src/test/resources/mock-data/json/order-valid-full.json; echo)
```

---

## Known guesses
These still need confirming:
- AWS MSK with **IAM** auth, rather than SCRAM or mTLS.
- **Aurora PostgreSQL**, not MySQL.
- Avro topics use the **AWS Glue Schema Registry**, not Confluent.
- The topic names, consumer group and DLQ name.
- The throttle limits (500, 200 and 500 per second).
- The order event shape and which fields are required. Each order has a single product, with no line items.
- The output message is the stored order as JSON.
- The replay endpoint has **no authentication**.
- The SQL has not yet been run against a real Postgres. Testcontainers tests for `OrderRepository` are a good
  next step.
