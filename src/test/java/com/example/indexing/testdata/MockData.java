package com.example.indexing.testdata;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/** Loads files from src/test/resources/mock-data. */
public final class MockData {

    private MockData() {
    }

    public static byte[] json(String name) {
        return bytes("/mock-data/json/" + name);
    }

    public static byte[] avro(String name) {
        return bytes("/mock-data/avro/" + name);
    }

    public static byte[] bytes(String path) {
        try (InputStream in = MockData.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalArgumentException("No test resource " + path);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
