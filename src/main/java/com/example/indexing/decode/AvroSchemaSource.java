package com.example.indexing.decode;

/** Where an AVRO topic's writer schema comes from. */
public enum AvroSchemaSource {
    /** Messages were written by the AWS Glue Schema Registry serializer (schema id in the message header bytes). */
    GLUE_SCHEMA_REGISTRY,
    /** Plain Avro binary with no header; the schema is the file at app.kafka.avro.schema-file. */
    SCHEMA_FILE
}
