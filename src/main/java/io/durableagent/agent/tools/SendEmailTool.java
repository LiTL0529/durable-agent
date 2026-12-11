package io.durableagent.agent.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.durableagent.agent.Tool;
import io.durableagent.agent.ToolContext;
import io.durableagent.agent.ToolSpec;
import io.durableagent.config.AgentProperties;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * A side effect that must happen exactly once even though the runtime executes activities at-least-once.
 * <p>
 * The "mail provider" here is a table whose primary key is the activity's idempotency key - the same contract
 * real providers offer (Stripe {@code Idempotency-Key}, SES/SendGrid message ids): if the worker crashes after
 * sending but before recording the result, the re-executed call carries the same key and is de-duplicated.
 */
@Component
public class SendEmailTool implements Tool {
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final AgentProperties props;

    public SendEmailTool(JdbcTemplate jdbc, ObjectMapper mapper, AgentProperties props) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.props = props;
    }

    @Override
    public ToolSpec spec() {
        try {
            return new ToolSpec("send_email", "Send an email. Requires human approval.", mapper.readTree("""
                    {"type":"object","properties":{"to":{"type":"string"},"subject":{"type":"string"},"body":{"type":"string"}},"required":["to","subject","body"]}"""));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public boolean requiresApproval() {
        return true;
    }

    @Override
    public String execute(JsonNode args, ToolContext ctx) throws Exception {
        Thread.sleep(props.tools().latency().toMillis());
        String to = args.path("to").asText();
        try {
            jdbc.update("INSERT INTO sent_email (idempotency_key, run_id, recipient, subject, body, sent_at) VALUES (?,?,?,?,?,?)",
                    ctx.idempotencyKey(), ctx.runId(), to, args.path("subject").asText(), args.path("body").asText(),
                    System.currentTimeMillis());
            return "sent to " + to;
        } catch (DuplicateKeyException e) {
            return "sent to " + to + " (duplicate delivery suppressed by idempotency key)";
        }
    }
}
