package io.durableagent.agent.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import io.durableagent.agent.Tool;
import io.durableagent.agent.ToolContext;
import io.durableagent.agent.ToolSpec;
import io.durableagent.config.AgentProperties;
import org.springframework.stereotype.Component;

@Component
public class WebSearchTool implements Tool {
    private final Corpus corpus;
    private final ObjectMapper mapper;
    private final AgentProperties props;

    public WebSearchTool(Corpus corpus, ObjectMapper mapper, AgentProperties props) {
        this.corpus = corpus;
        this.mapper = mapper;
        this.props = props;
    }

    @Override
    public ToolSpec spec() {
        return new ToolSpec("web_search", "Search the knowledge base. Returns a JSON array of {url, title, snippet}.",
                schema("""
                        {"type":"object","properties":{"query":{"type":"string","description":"search query"}},"required":["query"]}"""));
    }

    @Override
    public String execute(JsonNode args, ToolContext ctx) throws Exception {
        Thread.sleep(props.tools().latency().toMillis());
        ArrayNode out = mapper.createArrayNode();
        for (Corpus.Doc d : corpus.search(args.path("query").asText(), 5)) {
            String snippet = d.content().length() > 120 ? d.content().substring(0, 120) + "..." : d.content();
            out.addObject().put("url", d.url()).put("title", d.title()).put("snippet", snippet);
        }
        return mapper.writeValueAsString(out);
    }

    private JsonNode schema(String s) {
        try {
            return mapper.readTree(s);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
