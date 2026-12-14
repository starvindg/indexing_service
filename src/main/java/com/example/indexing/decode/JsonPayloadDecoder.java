package com.example.indexing.decode;

import com.example.indexing.consumer.InvalidPayloadException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public class JsonPayloadDecoder implements PayloadDecoder {

    private final JsonMapper jsonMapper;

    public JsonPayloadDecoder(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    @Override
    public JsonNode decode(String topic, byte[] value) {
        try {
            return jsonMapper.readTree(value);
        } catch (JacksonException e) {
            throw new InvalidPayloadException("Message on " + topic + " is not valid JSON", e);
        }
    }
}
