package io.durableagent.engine;

import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

@Component
public class WorkflowRegistry {
    private final Map<String, Workflow<?, ?>> workflows = new TreeMap<>();

    public WorkflowRegistry(List<Workflow<?, ?>> all) {
        for (Workflow<?, ?> w : all) {
            if (workflows.put(w.type(), w) != null) throw new IllegalStateException("duplicate workflow type " + w.type());
        }
    }

    @SuppressWarnings("unchecked")
    public <I, O> Workflow<I, O> get(String type) {
        Workflow<?, ?> w = workflows.get(type);
        if (w == null) throw new IllegalArgumentException("unknown workflow type: " + type);
        return (Workflow<I, O>) w;
    }

    public boolean has(String type) {
        return workflows.containsKey(type);
    }

    public Collection<String> types() {
        return workflows.keySet();
    }
}
