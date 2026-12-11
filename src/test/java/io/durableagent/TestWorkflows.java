package io.durableagent;

import io.durableagent.engine.ActivityFunction;
import io.durableagent.engine.ActivityOutcome;
import io.durableagent.engine.NonRetryableException;
import io.durableagent.engine.RetryPolicy;
import io.durableagent.engine.Workflow;
import io.durableagent.engine.WorkflowContext;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/** Small workflows that each exercise one engine feature. Execution counters let tests see real (non-replayed) runs. */
@TestConfiguration
public class TestWorkflows {
    public static final Map<String, AtomicInteger> EXECUTIONS = new ConcurrentHashMap<>();
    public static volatile boolean flipped;

    public static int executions(String runId, String step) {
        AtomicInteger n = EXECUTIONS.get(runId + "/" + step);
        return n == null ? 0 : n.get();
    }

    static void count(String runId, String step) {
        EXECUTIONS.computeIfAbsent(runId + "/" + step, k -> new AtomicInteger()).incrementAndGet();
    }

    public record Steps(int steps, int millis) {
    }

    public record Wait(long timeoutMillis) {
    }

    public record Empty() {
    }

    @Bean
    Workflow<Steps, Integer> stepsWorkflow() {
        return new Workflow<>() {
            public String type() {
                return "test-steps";
            }

            public Class<Steps> inputType() {
                return Steps.class;
            }

            public Integer run(WorkflowContext ctx, Steps in) {
                int sum = 0;
                for (int i = 0; i < in.steps(); i++) {
                    int idx = i;
                    sum += ctx.activity("step", Integer.class, RetryPolicy.DEFAULT, a -> {
                        count(a.runId(), "step" + idx);
                        Thread.sleep(in.millis());
                        return idx;
                    });
                }
                return sum;
            }
        };
    }

    @Bean
    Workflow<Empty, String> sleepWorkflow() {
        return new Workflow<>() {
            public String type() {
                return "test-sleep";
            }

            public Class<Empty> inputType() {
                return Empty.class;
            }

            public String run(WorkflowContext ctx, Empty in) {
                String a = ctx.activity("before", String.class, x -> {
                    count(x.runId(), "before");
                    return "a";
                });
                ctx.sleep(Duration.ofMillis(1200));
                String b = ctx.activity("after", String.class, x -> {
                    count(x.runId(), "after");
                    return "b";
                });
                return a + b;
            }
        };
    }

    @Bean
    Workflow<Wait, String> signalWorkflow() {
        return new Workflow<>() {
            public String type() {
                return "test-signal";
            }

            public Class<Wait> inputType() {
                return Wait.class;
            }

            public String run(WorkflowContext ctx, Wait in) {
                return ctx.awaitSignal("go", String.class, Duration.ofMillis(in.timeoutMillis())).orElse("timeout");
            }
        };
    }

    @Bean
    Workflow<Empty, String> nonDeterministicWorkflow() {
        return new Workflow<>() {
            public String type() {
                return "test-nondeterministic";
            }

            public Class<Empty> inputType() {
                return Empty.class;
            }

            public String run(WorkflowContext ctx, Empty in) {
                // simulates a deploy that changed workflow code while a run was suspended
                String first = ctx.activity(flipped ? "renamed" : "original", String.class, a -> "x");
                ctx.sleep(Duration.ofMillis(800));
                return first;
            }
        };
    }

    @Bean
    Workflow<Empty, String> parallelWorkflow() {
        return new Workflow<>() {
            public String type() {
                return "test-parallel";
            }

            public Class<Empty> inputType() {
                return Empty.class;
            }

            public String run(WorkflowContext ctx, Empty in) {
                List<ActivityFunction<String>> fns = List.of(
                        a -> "x",
                        a -> {
                            throw new NonRetryableException("boom");
                        },
                        a -> "z");
                List<ActivityOutcome<String>> out = ctx.parallel("branch", String.class, RetryPolicy.DEFAULT, fns);
                return out.stream().map(o -> o.isOk() ? o.value() : "ERR").collect(Collectors.joining(","));
            }
        };
    }

    @Bean
    Workflow<Empty, String> sideEffectWorkflow() {
        return new Workflow<>() {
            public String type() {
                return "test-side-effect";
            }

            public Class<Empty> inputType() {
                return Empty.class;
            }

            public String run(WorkflowContext ctx, Empty in) {
                String id = ctx.sideEffect("uuid", String.class, () -> UUID.randomUUID().toString());
                ctx.sleep(Duration.ofMillis(600)); // forces a suspend + full replay
                return id;
            }
        };
    }
}
