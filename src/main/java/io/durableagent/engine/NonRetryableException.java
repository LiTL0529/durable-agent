package io.durableagent.engine;

/** Thrown by an activity to fail immediately without retrying (e.g. invalid arguments). */
public class NonRetryableException extends RuntimeException {
    public NonRetryableException(String message) {
        super(message);
    }
}
