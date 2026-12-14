# Mock order data for tests

## JSON (`json/`)
| File | What it is | Expected result |
|---|---|---|
| order-valid-full.json | Every field filled in | Stored and published |
| order-valid-minimal.json | Only required fields; `amount` missing, so it is `unitPrice x quantity` (37.50) | Stored and published |
| order-status-update.json | Same order as `order-valid-full`, later `eventTime`, status SHIPPED | Updates the existing row |
| order-missing-fields.json | No `product.name`, no address, no amount | Dead-letter topic, no retries |
| order-bad-date.json | `purchaseDate` not ISO-8601 | Dead-letter topic, no retries |
| order-malformed.json | Truncated, not valid JSON | Dead-letter topic, no retries |

## Avro (`avro/`), schema `src/main/resources/avro/order-event.avsc`
| File | What it is |
|---|---|
| orders.avro | Avro container file holding the three valid JSON orders above as Avro records (readable with `avro-tools tojson`) |
| order-valid-full.bin, order-valid-minimal.bin, order-status-update.bin | Single records as plain Avro binary, exactly what a `SCHEMA_FILE` topic carries |
| order-malformed.bin | Bytes that are not valid Avro: dead-letter topic, no retries |

Regenerate the Avro files after changing the JSON or the schema:
```
mvn test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=com.example.indexing.testdata.MockAvroDataGenerator
```
