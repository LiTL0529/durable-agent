package io.durableagent.agent.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.durableagent.agent.Tool;
import io.durableagent.agent.ToolContext;
import io.durableagent.agent.ToolSpec;
import io.durableagent.config.AgentProperties;
import io.durableagent.engine.NonRetryableException;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

@Component
public class FetchPageTool implements Tool {
    private final Corpus corpus;
    private final ObjectMapper mapper;
    private final AgentProperties props;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NORMAL).build();

    public FetchPageTool(Corpus corpus, ObjectMapper mapper, AgentProperties props) {
        this.corpus = corpus;
        this.mapper = mapper;
        this.props = props;
    }

    @Override
    public ToolSpec spec() {
        try {
            return new ToolSpec("fetch_page", "Fetch a page by URL. Returns JSON {url, title, content}.", mapper.readTree("""
                    {"type":"object","properties":{"url":{"type":"string"}},"required":["url"]}"""));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public String execute(JsonNode args, ToolContext ctx) throws Exception {
        Thread.sleep(props.tools().latency().toMillis());
        String url = args.path("url").asText();
        var doc = corpus.byUrl(url);
        if (doc.isPresent()) {
            return mapper.createObjectNode().put("url", url).put("title", doc.get().title()).put("content", doc.get().content()).toString();
        }
        if (!props.tools().allowInternet() || !(url.startsWith("http://") || url.startsWith("https://"))) {
            throw new NonRetryableException("page not found: " + url);
        }
        HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        String text = resp.body().replaceAll("(?s)<script.*?</script>|<style.*?</style>", " ").replaceAll("<[^>]+>", " ")
                .replaceAll("\\s+", " ").trim();
        if (text.length() > 4000) text = text.substring(0, 4000);
        return mapper.createObjectNode().put("url", url).put("title", url).put("content", text).toString();
    }
}
