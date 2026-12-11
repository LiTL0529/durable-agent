package io.durableagent;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import io.durableagent.engine.RunStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@AutoConfigureMockMvc
class ApiTest extends EngineTestSupport {
    @Autowired
    MockMvc mvc;

    private String startBench(String extra) throws Exception {
        String body = mvc.perform(post("/api/runs").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"type\":\"bench\",\"input\":{\"steps\":3,\"activityMillis\":5}" + extra + "}"))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        return json.tree(body).get("runId").asText();
    }

    @Test
    void startInspectAndVerifyRuns() throws Exception {
        worker("api-node");
        String id = startBench("");
        awaitStatus(id, RunStatus.COMPLETED, Duration.ofSeconds(10));

        mvc.perform(get("/api/runs/" + id)).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.output").value(3));
        String events = mvc.perform(get("/api/runs/" + id + "/events")).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        JsonNode ev = json.tree(events);
        assertThat(ev.get(0).get("type").asText()).isEqualTo("RUN_CREATED");
        assertThat(ev.findValuesAsText("type")).contains("ACTIVITY_COMPLETED", "RUN_COMPLETED");

        mvc.perform(get("/api/verify")).andExpect(status().isOk()).andExpect(jsonPath("$.ok").value(true));
        mvc.perform(get("/api/stats")).andExpect(status().isOk()).andExpect(jsonPath("$.runsByStatus.COMPLETED").exists());
        mvc.perform(get("/api/runs/does-not-exist")).andExpect(status().isNotFound());
        mvc.perform(post("/api/runs/" + id + "/signals/x").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isConflict());
        mvc.perform(post("/api/runs").contentType(MediaType.APPLICATION_JSON).content("{\"type\":\"nope\",\"input\":{}}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void completionCallbackIsDeliveredThroughTheOutbox() throws Exception {
        BlockingQueue<String> received = new ArrayBlockingQueue<>(10);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", ex -> {
            received.add(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            ex.sendResponseHeaders(204, -1);
            ex.close();
        });
        server.start();
        try {
            worker("api-node");
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/hook";
            String id = startBench(",\"callbackUrl\":\"" + url + "\"");
            String payload = received.poll(15, TimeUnit.SECONDS);
            assertThat(payload).isNotNull();
            JsonNode p = json.tree(payload);
            assertThat(p.get("runId").asText()).isEqualTo(id);
            assertThat(p.get("status").asText()).isEqualTo("COMPLETED");
            assertThat(p.get("output").asInt()).isEqualTo(3);
        } finally {
            server.stop(0);
        }
    }
}
