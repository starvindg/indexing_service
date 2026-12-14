package com.example.indexing.decode;

import com.example.indexing.consumer.InvalidPayloadException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.kafka.common.serialization.Deserializer;
import tools.jackson.databind.JsonNode;

import java.io.IOException;

/** Decodes Avro either through a schema-registry deserializer or with a fixed schema. */
public class AvroPayloadDecoder implements PayloadDecoder {

    private final Deserializer<Object> registryDeserializer;   // set for GLUE_SCHEMA_REGISTRY
    private final GenericDatumReader<GenericRecord> fixedReader; // set for SCHEMA_FILE
    private final AvroJsonConverter converter;

    private AvroPayloadDecoder(Deserializer<Object> registryDeserializer, Schema fixedSchema, AvroJsonConverter converter) {
        this.registryDeserializer = registryDeserializer;
        this.fixedReader = fixedSchema == null ? null : new GenericDatumReader<>(fixedSchema);
        this.converter = converter;
    }

    public static AvroPayloadDecoder withRegistry(Deserializer<Object> deserializer, AvroJsonConverter converter) {
        return new AvroPayloadDecoder(deserializer, null, converter);
    }

    public static AvroPayloadDecoder withSchema(Schema schema, AvroJsonConverter converter) {
        return new AvroPayloadDecoder(null, schema, converter);
    }

    @Override
    public JsonNode decode(String topic, byte[] value) {
        Object datum;
        try {
            if (registryDeserializer != null) {
                datum = registryDeserializer.deserialize(topic, value);
            } else {
                datum = fixedReader.read(null, DecoderFactory.get().binaryDecoder(value, null));
            }
        } catch (IOException | RuntimeException e) {
            throw new InvalidPayloadException("Message on " + topic + " is not valid Avro", e);
        }
        return converter.toJson(datum);
    }
}
