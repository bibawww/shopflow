package com.shopflow.common.json;

/** Thrown for messages that can never be processed (malformed JSON). Not retried -> goes to DLT. */
public class EventDecodingException extends RuntimeException {
    public EventDecodingException(String message, Throwable cause) {
        super(message, cause);
    }
}
