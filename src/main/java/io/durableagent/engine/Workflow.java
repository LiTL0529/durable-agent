package io.durableagent.engine;

/**
 * Durable workflow code.
 * <p>
 * The engine may run {@link #run} many times for one run: after a crash, after a timer fires, after a signal arrives.
 * Each time it replays from the top, and every {@link WorkflowContext} call whose result is already in the event
 * history returns that recorded result instead of executing again. So the code must be <b>deterministic</b>: all
 * I/O, time, randomness and LLM calls go through the context, never directly.
 */
public interface Workflow<I, O> {
    String type();

    Class<I> inputType();

    O run(WorkflowContext ctx, I input);
}
