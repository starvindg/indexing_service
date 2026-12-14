# AGENTS.md

Notes for coding agents and contributors working in this repository. Read `README.md` first for what the
service does and how it is configured.

## Build, test, run
```bash
mvn verify                       # all tests; must pass before you finish
mvn test -Dtest=OrderEventParserTest              # one unit test class
mvn verify -Dtest=NONE -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=OrderPipelineIT   # integration test only
docker compose up -d && mvn spring-boot:run -Dspring-boot.run.profiles=local              # run locally
```
- Requires Java 21 and Maven 3.9+.
- Integration tests use an embedded Kafka broker, so Docker is not needed.
- The tests mock the database. If you add tests against real Postgres, use Testcontainers in a `*IT` class.

## Layout (`src/main/java/com/example/indexing`)
| Package | Responsibility |
|---|---|
| `config` | `@ConfigurationProperties` records (`AppKafkaProperties`, `ThrottleProperties`), the DLQ error handler (`KafkaErrorHandlingConfig`) and startup checks |
| `consumer` | `OrderEventListener`: the batch `@KafkaListener` that applies throttles and does `nack` backpressure. Also `InvalidPayloadException` |
| `decode` | Wire formats: `PayloadFormat` (JSON or AVRO) and `PayloadDecoders`, which picks a decoder per topic. The JSON and Avro decoders each produce a Jackson `JsonNode` |
| `order` | Business logic: `OrderEventParser` (JsonNode to `Order`, plus validation), `OrderRepository` (JdbcTemplate upsert) and `OrderProcessor` (decode, parse, save, publish; shared by the listener and DLQ replay) |
| `publish` | `OrderPublisher`: sends to the output topic |
| `throttle` | Bucket4j token buckets: `Throttle` and `Throttles` (consumer, database, publisher) |
| `retry` | `RetryPolicies` (Spring `RetryTemplate`), the `FIXED`, `EXPONENTIAL` and `EXPONENTIAL_JITTER` strategies, and `IncrementingBackOff` |
| `dlq` | Manual DLQ replay: `DlqReplayService` and `DlqReplayController` (`POST /admin/dlq/replay`) |

Resources: `application.yml` holds all config, `avro/order-event.avsc` holds the Avro schema, and
`db/migration/` holds the Flyway SQL.
Tests: these mirror the main packages. `it/` holds the embedded-Kafka tests, `testdata/` holds the mock data
helpers, and `src/test/resources/mock-data/` holds the JSON and Avro fixtures.

## Invariants: do not break these
1. **Never drop a message.** Every record must end up in one of three states: processed and committed,
   redelivered (`nack`), or published to the DLQ before its offset is committed.
2. **Throttling is backpressure, not failure.** If a throttle is empty, `nack` the rest of the batch. Never
   throw, sleep for a long time, or dead-letter the record.
3. **Poison messages are not retried.** Throw `InvalidPayloadException` for any input that can never succeed.
   `RetryPolicies.isPoison` decides what is poison. Keep it and the DLQ `dlq-reason` header consistent.
4. **Writes stay idempotent.** The `orders` upsert is keyed on `order_id` and guarded by `event_time`, so
   replays and duplicates must stay harmless.
5. **The listener and the replay share one pipeline.** Put business logic in `OrderProcessor` or
   `OrderEventParser`, not in the listener or the replay service.
6. **Configuration lives in `application.yml`.** Give every new setting an env var override
   (`${ENV_NAME:default}`) and a comment. Mark placeholder values with `# GUESS`.
7. **Blocking time per batch must stay under `max.poll.interval.ms`.** That time includes throttle waits and
   retry back-offs. Update `ThrottleSanityCheck` if you add another source of waiting.

## Conventions
- Java 21. Use records for value types and config, and constructor injection only (no field `@Autowired`).
- This is Spring Boot 4, so it uses **Jackson 3** (`tools.jackson.*`), not `com.fasterxml.jackson.*`. The
  Glue serde brings Jackson 2 for its own use only.
- Kafka values are `byte[]` end to end (`ByteArrayDeserializer` and `ByteArraySerializer`). Decoding happens
  in `decode`, not in Kafka deserializers, so a bad payload becomes a DLQ record instead of a container error.
- Make schema changes through a new Flyway file (`V2__...sql`). Never edit a migration that has been applied.
- When the order event shape changes, update all of these together: `OrderEventParser`, `order-event.avsc`,
  the JSON mock files, and the regenerated Avro mock files (see the `mock-data/README.md` command). Also
  update the tests and the README's "Order events" section.
- Tests use JUnit 5, AssertJ and Mockito. Load fixtures with `MockData.json(...)` and `MockData.avro(...)`.
- Write comments that explain *why*. Keep the README configuration reference in step with `application.yml`.

## Things to check with the owner before changing
- The output message format (consumers may depend on it).
- The DLQ topic name and headers (operations tooling may read them).
- Authentication for `/admin/dlq/replay`, which is open today.
- Anything listed under "Known guesses" in the README.
