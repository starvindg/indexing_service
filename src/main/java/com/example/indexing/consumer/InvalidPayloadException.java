package com.example.indexing.consumer;

/** The message can never be processed (e.g. not valid JSON). Sent straight to the dead-letter topic. */
public class InvalidPayloadException extends RuntimeException {

    public InvalidPayloadException(String message, Throwable cause) {
        super(message, cause);
    }
}
