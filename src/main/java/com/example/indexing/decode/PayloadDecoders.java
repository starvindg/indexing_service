package com.example.indexing.decode;

import com.amazonaws.services.schemaregistry.deserializers.GlueSchemaRegistryKafkaDeserializer;
import com.amazonaws.services.schemaregistry.utils.AWSSchemaRegistryConstants;
import com.amazonaws.services.schemaregistry.utils.AvroRecordType;
import com.example.indexing.config.AppKafkaProperties;
import com.example.indexing.config.AppKafkaProperties.InputTopic;
import org.apache.avro.Schema;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/** Picks the decoder for each topic from its configured format. Built once at startup. */
@Component
public class PayloadDecoders {

    private final Map<String, PayloadDecoder> byTopic = new HashMap<>();

    public PayloadDecoders(AppKafkaProperties props, JsonMapper jsonMapper, ResourceLoader resources) {
        var json = new JsonPayloadDecoder(jsonMapper);
        var converter = new AvroJsonConverter();
        Supplier<PayloadDecoder> glue = memoize(() -> AvroPayloadDecoder.withRegistry(glueDeserializer(props.avro()), converter));
        Supplier<PayloadDecoder> file = memoize(() -> AvroPayloadDecoder.withSchema(loadSchema(props.avro(), resources), converter));

        for (InputTopic t : props.inputTopics()) {
            PayloadDecoder decoder = switch (t.format()) {
                case JSON -> json;
                case AVRO -> switch (t.avroSchemaSource()) {
                    case GLUE_SCHEMA_REGISTRY -> glue.get();
                    case SCHEMA_FILE -> file.get();
                };
            };
            byTopic.put(t.name(), decoder);
        }
    }

    public JsonNode decode(String topic, byte[] value) {
        PayloadDecoder decoder = byTopic.get(topic);
        if (decoder == null) {
            throw new IllegalStateException("No format configured for topic " + topic);
        }
        return decoder.decode(topic, value);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static org.apache.kafka.common.serialization.Deserializer<Object> glueDeserializer(AppKafkaProperties.Avro avro) {
        if (!StringUtils.hasText(avro.glueRegion())) {
            throw new IllegalStateException("app.kafka.avro.glue-region must be set for AVRO topics using GLUE_SCHEMA_REGISTRY");
        }
        Map<String, Object> config = new HashMap<>();
        config.put(AWSSchemaRegistryConstants.AWS_REGION, avro.glueRegion());
        config.put(AWSSchemaRegistryConstants.AVRO_RECORD_TYPE, AvroRecordType.GENERIC_RECORD.getName());
        if (StringUtils.hasText(avro.glueRegistryName())) {
            config.put(AWSSchemaRegistryConstants.REGISTRY_NAME, avro.glueRegistryName());
        }
        var deserializer = new GlueSchemaRegistryKafkaDeserializer();
        deserializer.configure(config, false);
        return (org.apache.kafka.common.serialization.Deserializer) deserializer;
    }

    private static Schema loadSchema(AppKafkaProperties.Avro avro, ResourceLoader resources) {
        if (!StringUtils.hasText(avro.schemaFile())) {
            throw new IllegalStateException("app.kafka.avro.schema-file must be set for AVRO topics using SCHEMA_FILE");
        }
        try (InputStream in = resources.getResource(avro.schemaFile()).getInputStream()) {
            return new Schema.Parser().parse(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read Avro schema " + avro.schemaFile(), e);
        }
    }

    private static <T> Supplier<T> memoize(Supplier<T> s) {
        return new Supplier<>() {
            private T value;

            @Override
            public synchronized T get() {
                if (value == null) {
                    value = s.get();
                }
                return value;
            }
        };
    }
}
