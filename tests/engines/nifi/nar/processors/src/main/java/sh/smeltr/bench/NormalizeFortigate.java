package sh.smeltr.bench;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.commons.csv.CSVRecord;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.processor.ProcessContext;

/**
 * tests/reference/fortigate.rs's mapping of FortiGate's key-value syslog to ECS, and the source host from the asset
 * inventory. The keys the mapping does not read go under {@code fortinet}.
 */
@Tags({"fortigate", "fortinet", "syslog", "ecs"})
@CapabilityDescription("Maps FortiGate's key-value syslog to ECS, with the source host from an asset inventory CSV.")
public class NormalizeFortigate extends LineMapper {
    static final PropertyDescriptor ASSETS = file("Assets");

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final Map<String, String> TRANSPORTS = Map.of("6", "tcp", "17", "udp", "1", "icmp");

    /** Each inventoried address's hostname, owner, criticality and OS. */
    private volatile Map<String, CSVRecord> assets;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return List.of(ASSETS);
    }

    @OnScheduled
    public void open(ProcessContext context) throws IOException {
        Map<String, CSVRecord> rows = new HashMap<>();
        for (CSVRecord row : csv(context.getProperty(ASSETS).getValue())) {
            rows.putIfAbsent(row.get("ip"), row);
        }
        assets = rows;
    }

    @Override
    protected void map(String line, Consumer<ObjectNode> out) throws IOException {
        // `<pri>` and then the pairs.
        Map<String, String> f = pairs(line.substring(line.indexOf('>') + 1));
        ObjectNode doc = NODES.objectNode();
        set(doc, "@timestamp", LocalDateTime.parse(f.remove("date") + " " + f.remove("time"), TIME)
                .toInstant(ZoneOffset.UTC).toString());
        set(doc, "event.dataset", "fortinet." + f.remove("type"));
        set(doc, "event.action", f.remove("action"));
        set(doc, "event.severity", f.remove("level"));
        String seconds = f.remove("duration");
        if (seconds != null) {
            set(doc, "event.duration", NODES.numberNode(Long.parseLong(seconds) * 1_000_000_000L));
        }
        String srcip = f.remove("srcip");
        set(doc, "source.ip", srcip);
        set(doc, "source.port", number(f.remove("srcport")));
        set(doc, "source.bytes", number(f.remove("sentbyte")));
        set(doc, "destination.ip", f.remove("dstip"));
        set(doc, "destination.port", number(f.remove("dstport")));
        set(doc, "destination.bytes", number(f.remove("rcvdbyte")));
        String proto = f.remove("proto");
        set(doc, "network.transport", TRANSPORTS.getOrDefault(proto, proto));
        set(doc, "network.application", f.remove("app"));
        set(doc, "observer.name", f.remove("devname"));
        set(doc, "observer.vendor", "Fortinet");
        set(doc, "observer.product", "FortiGate");
        set(doc, "rule.id", f.remove("policyid"));
        CSVRecord asset = srcip == null ? null : assets.get(srcip);
        if (asset != null) {
            set(doc, "source.asset.hostname", asset.get("hostname"));
            set(doc, "source.asset.owner", asset.get("owner"));
            set(doc, "source.asset.criticality", asset.get("criticality"));
            set(doc, "source.asset.os", asset.get("os"));
        }
        ObjectNode fortinet = doc.putObject("fortinet");
        f.forEach(fortinet::put);
        out.accept(doc);
    }

    private static com.fasterxml.jackson.databind.JsonNode number(String n) {
        return n == null ? null : NODES.numberNode(Long.parseLong(n));
    }

    /** `key=value` pairs split on spaces, a value with spaces in double quotes, which are taken off. */
    private static Map<String, String> pairs(String body) {
        Map<String, String> pairs = new LinkedHashMap<>();
        int at = 0;
        int n = body.length();
        while (at < n) {
            while (at < n && body.charAt(at) == ' ') {
                at++;
            }
            int eq = body.indexOf('=', at);
            if (eq < 0) {
                break;
            }
            String key = body.substring(at, eq);
            int end;
            String value;
            if (eq + 1 < n && body.charAt(eq + 1) == '"') {
                end = body.indexOf('"', eq + 2);
                value = body.substring(eq + 2, end);
                end++;
            } else {
                end = body.indexOf(' ', eq + 1);
                if (end < 0) {
                    end = n;
                }
                value = body.substring(eq + 1, end);
            }
            pairs.put(key, value);
            at = end;
        }
        return pairs;
    }
}
