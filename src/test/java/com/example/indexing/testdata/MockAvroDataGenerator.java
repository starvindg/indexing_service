package com.example.indexing.testdata;

import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

/**
 * Builds the Avro mock files in src/test/resources/mock-data/avro from the JSON mock orders,
 * so the JSON and Avro test data always describe the same orders.
 */
public final class MockAvroDataGenerator {

    static final List<String> VALID = List.of("order-valid-full", "order-valid-minimal", "order-status-update");

    public static void main(String[] args) throws IOException {
        Path root = Path.of(args.length > 0 ? args[0] : "src/test/resources/mock-data");
        Schema schema = new Schema.Parser().parse(new File("src/main/resources/avro/order-event.avsc"));
        JsonMapper json = JsonMapper.builder().build();
        Path avroDir = Files.createDirectories(root.resolve("avro"));

        try (var file = new DataFileWriter<GenericRecord>(new GenericDatumWriter<>(schema))) {
            file.create(schema, avroDir.resolve("orders.avro").toFile());
            for (String name : VALID) {
                GenericRecord record = toAvro(json.readTree(root.resolve("json/" + name + ".json").toFile()), schema);
                file.append(record);
                Files.write(avroDir.resolve(name + ".bin"), encode(record, schema));
            }
        }
        byte[] junk = new byte[64];
        java.util.Arrays.fill(junk, (byte) 0xFF);   // an Avro varint that never ends: always invalid
        Files.write(avroDir.resolve("order-malformed.bin"), junk);
        System.out.println("Wrote Avro mock data to " + avroDir.toAbsolutePath());
    }

    public static byte[] encode(GenericRecord record, Schema schema) throws IOException {
        var out = new ByteArrayOutputStream();
        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(schema).write(record, enc);
        enc.flush();
        return out.toByteArray();
    }

    static GenericRecord toAvro(JsonNode node, Schema schema) {
        var record = new GenericData.Record(schema);
        for (Schema.Field f : schema.getFields()) {
            JsonNode v = node.path(f.name());
            record.put(f.name(), v.isMissingNode() || v.isNull() ? f.defaultVal() == null ? null : defaultFor(f) : value(v, f.schema()));
        }
        return record;
    }

    private static Object defaultFor(Schema.Field f) {
        Object d = f.defaultVal();
        return d == org.apache.avro.JsonProperties.NULL_VALUE ? null : d;
    }

    private static Object value(JsonNode v, Schema s) {
        if (s.getType() == Schema.Type.UNION) {
            return value(v, s.getTypes().stream().filter(t -> t.getType() != Schema.Type.NULL).findFirst().orElseThrow());
        }
        return switch (s.getType()) {
            case RECORD -> toAvro(v, s);
            case STRING -> v.asString();
            case INT -> v.asInt();
            case LONG -> s.getLogicalType() instanceof LogicalTypes.TimestampMillis
                    ? Instant.parse(v.asString()).toEpochMilli() : v.asLong();
            case BYTES -> {
                var dec = (LogicalTypes.Decimal) s.getLogicalType();
                BigDecimal d = new BigDecimal(v.asString()).setScale(dec.getScale(), RoundingMode.HALF_UP);
                ByteBuffer b = new Conversions.DecimalConversion().toBytes(d, s, dec);
                yield b;
            }
            default -> throw new IllegalArgumentException("Unhandled " + s.getType());
        };
    }
}
