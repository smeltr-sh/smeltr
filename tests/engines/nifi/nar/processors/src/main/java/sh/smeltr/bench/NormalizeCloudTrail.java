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

/**
 * tests/reference/cloudtrail.rs's mapping to ECS: a delivery's events, a document each, and what the mapping does not
 * read under {@code aws.cloudtrail}.
 */
@Tags({"aws", "cloudtrail", "ecs"})
@CapabilityDescription("Maps each event of a CloudTrail delivery to an ECS document.")
public class NormalizeCloudTrail extends LineMapper {
    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return List.of();
    }

    @Override
    protected void map(String line, Consumer<ObjectNode> out) throws IOException {
        for (JsonNode event : JSON.readTree(line).path("Records")) {
            ObjectNode e = (ObjectNode) event;
            ObjectNode doc = NODES.objectNode();
            set(doc, "@timestamp", Instant.parse(e.remove("eventTime").asText()).toString());
            set(doc, "event.action", e.remove("eventName"));
            set(doc, "event.provider", e.remove("eventSource"));
            JsonNode error = e.remove("errorCode");
            boolean failed = error != null && !error.isNull();
            set(doc, "event.outcome", failed ? "failure" : "success");
            JsonNode who = e.remove("userIdentity");
            if (who != null) {
                set(doc, "user.id", get(who, "arn"));
                set(doc, "user.type", get(who, "type"));
            }
            set(doc, "source.ip", e.remove("sourceIPAddress"));
            set(doc, "cloud.provider", "aws");
            set(doc, "cloud.region", e.remove("awsRegion"));
            set(doc, "cloud.account.id", e.remove("recipientAccountId"));
            if (error != null) {
                e.set("error_code", error);
            }
            set(doc, "aws.cloudtrail", e);
            out.accept(doc);
        }
    }
}
