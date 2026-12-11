package io.durableagent.agent.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.durableagent.agent.Tool;
import io.durableagent.agent.ToolContext;
import io.durableagent.agent.ToolSpec;
import io.durableagent.config.AgentProperties;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Naturally idempotent: the file is keyed by run id and written atomically (temp file + move). */
@Component
public class WriteReportTool implements Tool {
    private final ObjectMapper mapper;
    private final AgentProperties props;

    public WriteReportTool(ObjectMapper mapper, AgentProperties props) {
        this.mapper = mapper;
        this.props = props;
    }

    @Override
    public ToolSpec spec() {
        try {
            return new ToolSpec("write_report", "Save the final markdown report. Returns the saved path.", mapper.readTree("""
                    {"type":"object","properties":{"title":{"type":"string"},"content":{"type":"string","description":"markdown"}},"required":["title","content"]}"""));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public String execute(JsonNode args, ToolContext ctx) throws Exception {
        Thread.sleep(props.tools().latency().toMillis());
        Path dir = Path.of(props.dataDir(), "reports");
        Files.createDirectories(dir);
        Path target = dir.resolve(ctx.runId() + ".md");
        Path tmp = Files.createTempFile(dir, ctx.runId(), ".tmp");
        Files.writeString(tmp, args.path("content").asText(), StandardCharsets.UTF_8);
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        return target.toString().replace('\\', '/');
    }
}
