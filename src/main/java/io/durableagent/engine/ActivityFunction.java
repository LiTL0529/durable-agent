package io.durableagent.engine;

@FunctionalInterface
public interface ActivityFunction<T> {
    T apply(ActivityContext ctx) throws Exception;
}
