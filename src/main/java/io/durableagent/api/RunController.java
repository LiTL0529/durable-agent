package io.durableagent.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.durableagent.agent.AgentWorkflow;
import io.durableagent.engine.HistoryEvent;
import io.durableagent.engine.Json;
import io.durableagent.engine.RunStatus;
import io.durableagent.engine.WorkflowClient;
import io.durableagent.engine.WorkflowRun;
import io.durableagent.engine.WorkflowStore;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

@RestController
@RequestMapping("/api/runs")
public class RunController {
    public record StartRequest(String type, JsonNode input, String callbackUrl) {
    }

    private final WorkflowClient client;
    private final WorkflowStore store;
    private final Json json;

    public RunController(WorkflowClient client, WorkflowStore store, Json json) {
        this.client = client;
        this.store = store;
        this.json = json;
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> start(@RequestBody StartRequest req) {
        String type = req.type() == null ? AgentWorkflow.TYPE : req.type();
        String id = client.start(type, req.input() == null ? json.tree("{}") : req.input(), req.callbackUrl());
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of("runId", id));
    }

    @GetMapping
    public List<RunView.Run> list(@RequestParam(required = false) RunStatus status, @RequestParam(defaultValue = "50") int limit) {
        return store.list(status, Math.min(limit, 500)).stream().map(r -> RunView.of(r, json)).toList();
    }

    @GetMapping("/{id}")
    public RunView.Run get(@PathVariable String id) {
        return RunView.of(find(id), json);
    }

    @GetMapping("/{id}/events")
    public List<RunView.Event> events(@PathVariable String id, @RequestParam(defaultValue = "0") long after,
                                      @RequestParam(defaultValue = "500") int limit) {
        find(id);
        return store.events(id, after, Math.min(limit, 2000)).stream().map(RunView::of).toList();
    }

    /**
     * Live timeline as Server-Sent Events. Event ids are database ids, so a reconnecting browser resumes exactly
     * after the last event it saw (Last-Event-ID) - on any node, since all state is in the database.
     */
    @GetMapping(value = "/{id}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(@PathVariable String id,
                             @RequestHeader(value = "Last-Event-ID", required = false) Long lastEventId,
                             @RequestParam(required = false) Long after) {
        find(id);
        SseEmitter emitter = new SseEmitter(0L);
        long start = lastEventId != null ? lastEventId : (after != null ? after : 0L);
        Thread.ofVirtual().name("sse-" + id).start(() -> {
            long cursor = start;
            long deadline = System.currentTimeMillis() + 3_600_000;
            try {
                while (System.currentTimeMillis() < deadline) {
                    List<HistoryEvent> batch = store.events(id, cursor, 200);
                    for (HistoryEvent e : batch) {
                        emitter.send(SseEmitter.event().id(Long.toString(e.id())).name("event").data(RunView.of(e)));
                        cursor = e.id();
                    }
                    if (batch.isEmpty()) {
                        WorkflowRun run = store.find(id).orElseThrow();
                        emitter.send(SseEmitter.event().name("run").data(RunView.of(run, json)));
                        if (run.status().terminal()) break;
                        Thread.sleep(400);
                    }
                }
                emitter.complete();
            } catch (IOException | IllegalStateException e) {
                // client went away
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                emitter.completeWithError(e);
            }
        });
        return emitter;
    }

    @PostMapping("/{id}/signals/{name}")
    public ResponseEntity<Map<String, Object>> signal(@PathVariable String id, @PathVariable String name,
                                                      @RequestBody(required = false) JsonNode payload) {
        boolean ok = client.signal(id, name, payload);
        return ok ? ResponseEntity.accepted().body(Map.of("runId", id, "signal", name))
                : ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", "run not found or already finished"));
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<Map<String, Object>> cancel(@PathVariable String id) {
        boolean ok = client.cancel(id);
        return ok ? ResponseEntity.accepted().body(Map.of("runId", id, "cancel", "requested"))
                : ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", "run not found or already finished"));
    }

    private WorkflowRun find(String id) {
        return store.find(id).orElseThrow(() -> new NoSuchElementException("run " + id + " not found"));
    }
}
