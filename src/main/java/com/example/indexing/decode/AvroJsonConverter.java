package com.example.indexing.decode;

import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Base64;
import java.util.Collection;
import java.util.Map;

/**
 * Converts an Avro datum to a JSON tree. Logical types become readable values:
 * decimals become numbers, timestamps become ISO-8601 strings, dates become yyyy-MM-dd.
 */
public class AvroJsonConverter {

    private static final JsonNodeFactory NODES = JsonNodeFactory.instance;
    private static final Conversions.DecimalConversion DECIMALS = new Conversions.DecimalConversion();

    public JsonNode toJson(Object datum) {
        if (datum instanceof GenericRecord record) {
            return convert(record, record.getSchema());
        }
        throw new IllegalArgumentException("Expected an Avro record but got " + (datum == null ? "null" : datum.getClass()));
    }

    private JsonNode convert(Object value, Schema schema) {
        if (value == null) {
            return NODES.nullNode();
        }
        LogicalType logical = schema.getLogicalType();
        switch (schema.getType()) {
            case UNION -> {
                int branch = GenericData.get().resolveUnion(schema, value);
                return convert(value, schema.getTypes().get(branch));
            }
            case RECORD -> {
                GenericRecord record = (GenericRecord) value;
                ObjectNode node = NODES.objectNode();
                for (Schema.Field f : schema.getFields()) {
                    node.set(f.name(), convert(record.get(f.name()), f.schema()));
                }
                return node;
            }
            case ARRAY -> {
                ArrayNode node = NODES.arrayNode();
                for (Object item : (Collection<?>) value) {
                    node.add(convert(item, schema.getElementType()));
                }
                return node;
            }
            case MAP -> {
                ObjectNode node = NODES.objectNode();
                for (Map.Entry<?, ?> e : ((Map<?, ?>) value).entrySet()) {
                    node.set(e.getKey().toString(), convert(e.getValue(), schema.getValueType()));
                }
                return node;
            }
            case STRING, ENUM -> {
                return NODES.stringNode(value.toString());
            }
            case BOOLEAN -> {
                return NODES.booleanNode((Boolean) value);
            }
            case INT -> {
                if (logical instanceof LogicalTypes.Date) {
                    return NODES.stringNode(LocalDate.ofEpochDay((Integer) value).toString());
                }
                return NODES.numberNode((Integer) value);
            }
            case LONG -> {
                long l = (Long) value;
                if (logical instanceof LogicalTypes.TimestampMillis || logical instanceof LogicalTypes.LocalTimestampMillis) {
                    return NODES.stringNode(Instant.ofEpochMilli(l).toString());
                }
                if (logical instanceof LogicalTypes.TimestampMicros || logical instanceof LogicalTypes.LocalTimestampMicros) {
                    return NODES.stringNode(Instant.EPOCH.plusNanos(l * 1000).toString());
                }
                return NODES.numberNode(l);
            }
            case FLOAT -> {
                return NODES.numberNode((Float) value);
            }
            case DOUBLE -> {
                return NODES.numberNode((Double) value);
            }
            case BYTES -> {
                ByteBuffer buf = ((ByteBuffer) value).duplicate();
                if (logical instanceof LogicalTypes.Decimal) {
                    BigDecimal d = DECIMALS.fromBytes(buf, schema, logical);
                    return NODES.numberNode(d);
                }
                byte[] bytes = new byte[buf.remaining()];
                buf.get(bytes);
                return NODES.stringNode(Base64.getEncoder().encodeToString(bytes));
            }
            case FIXED -> {
                GenericFixed fixed = (GenericFixed) value;
                if (logical instanceof LogicalTypes.Decimal) {
                    return NODES.numberNode(DECIMALS.fromFixed(fixed, schema, logical));
                }
                return NODES.stringNode(Base64.getEncoder().encodeToString(fixed.bytes()));
            }
            case NULL -> {
                return NODES.nullNode();
            }
            default -> throw new IllegalArgumentException("Unsupported Avro type " + schema.getType());
        }
    }
}
