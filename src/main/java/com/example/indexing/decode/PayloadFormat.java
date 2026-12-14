package com.example.indexing.decode;

/** How a topic's message values are encoded. Set per topic in application.yml. */
public enum PayloadFormat {
    /** UTF-8 JSON text. */
    JSON,
    /** Avro binary; see {@link AvroSchemaSource} for how the schema is found. */
    AVRO
}
