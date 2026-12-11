package io.durableagent.bench;

import io.durableagent.engine.RetryPolicy;
import io.durableagent.engine.Workflow;
import io.durableagent.engine.WorkflowContext;
import org.springframework.stereotype.Component;

/**
 * Synthetic workload for throughput and chaos tests: N sequential activities, each sleeping a fixed time and
 * returning its index. After a chaos run every completed bench run must have exactly N activity events with
 * seq 0..N-1 - see {@code GET /api/verify}.
 */
@Component
public class BenchWorkflow implements Workflow<BenchWorkflow.Input, Integer> {
    public record Input(int steps, int activityMillis) {
    }

    @Override
    public String type() {
        return "bench";
    }

    @Override
    public Class<Input> inputType() {
        return Input.class;
    }

    @Override
    public Integer run(WorkflowContext ctx, Input in) {
        int sum = 0;
        for (int i = 0; i < in.steps(); i++) {
            int index = i;
            sum += ctx.activity("step", Integer.class, RetryPolicy.DEFAULT, a -> {
                if (in.activityMillis() > 0) Thread.sleep(in.activityMillis());
                return index;
            });
        }
        return sum;
    }
}
