package com.example.indexing.decode;

import tools.jackson.databind.JsonNode;

/** Turns a raw message value into a JSON tree, so the business logic does not care about the wire format. */
public interface PayloadDecoder {

    JsonNode decode(String topic, byte[] value);
}
