package com.example.indexing.config;

import com.example.indexing.decode.AvroSchemaSource;
import com.example.indexing.decode.PayloadFormat;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.util.List;

/** Settings under {@code app.kafka}: which topics to read and in what format, where to publish, retries. */
@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record AppKafkaProperties(
        @NotEmpty @Valid List<InputTopic> inputTopics,
        @NotBlank String outputTopic,
        @NotNull @Valid DeadLetter deadLetter,
        @Min(1) long publishTimeoutMs,
        @NotNull @Valid Avro avro) {

    /**
     * One topic this service consumes.
     *
     * @param name             Kafka topic name
     * @param format           JSON or AVRO: how the message value is encoded
     * @param avroSchemaSource only for AVRO: where the writer schema comes from
     */
    public record InputTopic(
            @NotBlank String name,
            @NotNull PayloadFormat format,
            @DefaultValue("GLUE_SCHEMA_REGISTRY") AvroSchemaSource avroSchemaSource) {
    }

    /** The dead-letter topic: where a message goes once it can't be processed. */
    public record DeadLetter(@NotBlank String topic, @Min(1) long publishTimeoutMs) {
    }

    /** Shared settings for every AVRO topic. */
    public record Avro(String glueRegion, String glueRegistryName, String schemaFile) {
    }

    public String[] topicNames() {
        return inputTopics.stream().map(InputTopic::name).toArray(String[]::new);
    }
}
