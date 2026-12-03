package sh.smeltr.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.function.Consumer;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;

/** tests/reference/k8s.rs's mapping to ECS: Fluent Bit's envelope, and the app's line inside it, JSON or text. */
@Tags({"kubernetes", "fluent-bit", "ecs"})
@CapabilityDescription("Maps Fluent Bit's Kubernetes container log records to ECS.")
public class NormalizeK8s extends LineMapper {
    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return List.of();
    }

    @Override
    protected void map(String line, Consumer<ObjectNode> out) throws IOException {
        JsonNode r = JSON.readTree(line);
        ObjectNode doc = NODES.objectNode();
        set(doc, "@timestamp", Instant.parse(text(r, "time")).toString());
        set(doc, "stream", get(r, "stream"));
        String log = text(r, "log");
        set(doc, "message", log);
        // A line that is not JSON stays the message.
        JsonNode app = json(log);
        if (app != null && app.isObject()) {
            JsonNode msg = get(app, "msg");
            if (msg != null) {
                set(doc, "message", msg);
            }
            set(doc, "log.level", get(app, "level"));
            set(doc, "trace.id", get(app, "trace_id"));
        }
        set(doc, "orchestrator.namespace", get(r, "kubernetes.namespace_name"));
        set(doc, "orchestrator.pod", get(r, "kubernetes.pod_name"));
        set(doc, "orchestrator.container", get(r, "kubernetes.container_name"));
        out.accept(doc);
    }

    private static JsonNode json(String text) {
        try {
            return JSON.readTree(text);
        } catch (IOException e) {
            return null;
        }
    }
}
