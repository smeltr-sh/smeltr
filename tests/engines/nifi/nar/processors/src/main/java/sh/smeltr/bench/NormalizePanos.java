package sh.smeltr.bench;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.maxmind.db.CHMCache;
import com.maxmind.db.Reader;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import org.apache.commons.csv.CSVRecord;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.processor.ProcessContext;

/** tests/panos's mapping of PAN-OS TRAFFIC to ECS, and the site, the user and the App-ID from the company's tables. */
@Tags({"panos", "palo alto", "syslog", "ecs"})
@CapabilityDescription("Maps PAN-OS TRAFFIC syslog to ECS, with the source's site from a MaxMind DB, and the user and"
        + " the application from CSV files.")
public class NormalizePanos extends LineMapper {
    static final PropertyDescriptor SITES = file("Sites Database");
    static final PropertyDescriptor DIRECTORY = file("Directory");
    static final PropertyDescriptor APPS = file("Applications");

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm:ss");

    private volatile Reader sites;
    /** Each account's directory row. */
    private volatile Map<String, CSVRecord> directory;
    /** Each App-ID's catalogue row. */
    private volatile Map<String, CSVRecord> apps;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return List.of(SITES, DIRECTORY, APPS);
    }

    @OnScheduled
    public void open(ProcessContext context) throws IOException {
        sites = new Reader(new File(context.getProperty(SITES).getValue()), new CHMCache());
        directory = keyed(context.getProperty(DIRECTORY).getValue(), "account");
        apps = keyed(context.getProperty(APPS).getValue(), "name");
    }

    @OnStopped
    public void close() throws IOException {
        if (sites != null) {
            sites.close();
        }
    }

    private static Map<String, CSVRecord> keyed(String path, String key) throws IOException {
        Map<String, CSVRecord> rows = new HashMap<>();
        for (CSVRecord row : csv(path)) {
            rows.putIfAbsent(row.get(key), row);
        }
        return rows;
    }

    private static final Pattern SPACES = Pattern.compile(" +");

    @Override
    protected void map(String line, Consumer<ObjectNode> out) throws IOException {
        // `<pri>Mmm dd hh:mm:ss relay ` and then the firewall's comma-separated columns.
        String[] head = SPACES.split(line, 5);
        String[] f = head[4].split(",", -1);
        String action = f[30];
        long elapsed = Long.parseLong(f[36]);
        long sent = Long.parseLong(f[32]);
        long received = Long.parseLong(f[33]);
        long packetsSent = Long.parseLong(f[44]);
        long packetsReceived = Long.parseLong(f[45]);
        String user = f[12];
        ObjectNode doc = NODES.objectNode();
        set(doc, "@timestamp", LocalDateTime.parse(f[1], TIME).toInstant(ZoneOffset.UTC).toString());
        set(doc, "event.dataset", "panw.traffic");
        set(doc, "event.module", "panw");
        set(doc, "event.kind", "event");
        set(doc, "event.category", "network");
        set(doc, "event.action", action.toLowerCase());
        set(doc, "event.outcome", action.equals("allow") ? "success" : "failure");
        set(doc, "event.duration", NODES.numberNode(elapsed * 1_000_000_000L));
        set(doc, "source.ip", f[7]);
        set(doc, "source.port", NODES.numberNode(Long.parseLong(f[24])));
        set(doc, "source.bytes", NODES.numberNode(sent));
        set(doc, "source.packets", NODES.numberNode(packetsSent));
        set(doc, "source.nat.ip", f[9]);
        set(doc, "destination.ip", f[8]);
        set(doc, "destination.port", NODES.numberNode(Long.parseLong(f[25])));
        set(doc, "destination.bytes", NODES.numberNode(received));
        set(doc, "destination.packets", NODES.numberNode(packetsReceived));
        set(doc, "network.transport", f[29]);
        set(doc, "network.protocol", f[14]);
        set(doc, "network.bytes", NODES.numberNode(sent + received));
        set(doc, "network.packets", NODES.numberNode(packetsSent + packetsReceived));
        set(doc, "network.direction", f[16].equals("trust") ? "outbound" : "inbound");
        set(doc, "rule.name", f[11]);
        set(doc, "user.name", user.substring(user.lastIndexOf('\\') + 1));
        set(doc, "observer.name", f[52]);
        set(doc, "observer.serial_number", f[2]);
        set(doc, "observer.ingress.zone", f[16]);
        set(doc, "observer.ingress.interface.name", f[18]);
        set(doc, "observer.egress.zone", f[17]);
        set(doc, "observer.egress.interface.name", f[19]);
        set(doc, "panw.session_id", f[22]);
        set(doc, "panw.category", f[37]);
        set(doc, "panw.session_end_reason", f[46]);
        set(doc, "panw.subtype", f[4]);
        Map<?, ?> site = sites.get(InetAddress.getByName(f[7]), Map.class);
        if (site != null) {
            set(doc, "source.site", value(site, "site"));
            set(doc, "source.tier", value(site, "tier"));
            set(doc, "organization.id", value(site, "business_unit"));
        }
        CSVRecord person = directory.get(user);
        if (person != null) {
            set(doc, "user.department", person.get("department"));
            set(doc, "user.full_name", person.get("full_name"));
        }
        CSVRecord app = apps.get(f[14]);
        if (app != null) {
            set(doc, "panw.app_category", app.get("category"));
            set(doc, "panw.app_risk", NODES.numberNode(Long.parseLong(app.get("risk"))));
        }
        out.accept(doc);
    }
}
