package io.durableagent.engine;

public record ActivityOutcome<T>(T value, String error) {
    public static <T> ActivityOutcome<T> ok(T value) {
        return new ActivityOutcome<>(value, null);
    }

    public static <T> ActivityOutcome<T> failed(String error) {
        return new ActivityOutcome<>(null, error);
    }

    public boolean isOk() {
        return error == null;
    }
}
