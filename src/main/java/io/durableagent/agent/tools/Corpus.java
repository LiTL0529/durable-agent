package io.durableagent.agent.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/**
 * A small bundled knowledge base that stands in for a web search API, so the demo agent runs offline and its
 * results are reproducible. Scoring: overlap of query terms (latin words + CJK character bigrams).
 */
@Component
public class Corpus {
    public record Doc(String url, String title, String content) {
    }

    private final List<Doc> docs = new ArrayList<>();

    public Corpus(ObjectMapper mapper) throws IOException {
        try (InputStream in = new ClassPathResource("corpus.json").getInputStream()) {
            for (JsonNode d : mapper.readTree(in)) {
                docs.add(new Doc(d.path("url").asText(), d.path("title").asText(), d.path("content").asText()));
            }
        }
    }

    public List<Doc> search(String query, int limit) {
        Set<String> q = terms(query);
        record Scored(Doc doc, int score) {
        }
        List<Scored> scored = new ArrayList<>();
        for (Doc d : docs) {
            Set<String> title = terms(d.title());
            Set<String> body = terms(d.content());
            int s = 0;
            for (String t : q) {
                if (title.contains(t)) s += 3;
                if (body.contains(t)) s += 1;
            }
            if (s > 0) scored.add(new Scored(d, s));
        }
        scored.sort(Comparator.comparingInt(Scored::score).reversed());
        return scored.stream().limit(limit).map(Scored::doc).toList();
    }

    public Optional<Doc> byUrl(String url) {
        return docs.stream().filter(d -> d.url().equals(url)).findFirst();
    }

    static Set<String> terms(String text) {
        Set<String> out = new HashSet<>();
        String t = text.toLowerCase(Locale.ROOT);
        StringBuilder word = new StringBuilder();
        char prevCjk = 0;
        for (int i = 0; i < t.length(); i++) {
            char c = t.charAt(i);
            boolean cjk = c >= 0x4E00 && c <= 0x9FFF;
            if (cjk) {
                if (prevCjk != 0) out.add("" + prevCjk + c);
                prevCjk = c;
            } else {
                prevCjk = 0;
            }
            if (Character.isLetterOrDigit(c) && !cjk) {
                word.append(c);
            } else {
                if (word.length() > 1) out.add(word.toString());
                word.setLength(0);
            }
        }
        if (word.length() > 1) out.add(word.toString());
        return out;
    }
}
