package sh.smeltr.bench;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.csv.CSVRecord;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.processor.ProcessContext;

/**
 * tests/reference/asa.rs's mapping of Cisco ASA syslog to ECS: the envelope every message shares, a parse for each
 * message id the mapping knows, the interfaces' zones, and the field mapping. An id it does not know keeps its text as
 * the message.
 */
@Tags({"cisco", "asa", "syslog", "ecs"})
@CapabilityDescription("Maps Cisco ASA syslog to ECS, with each interface's zone from a table of patterns.")
public class NormalizeAsa extends LineMapper {
    static final PropertyDescriptor ZONES = file("Zones");

    private static final Pattern ENVELOPE = Pattern.compile(
            "^<(?<pri>\\d+)>(?<time>\\w{3} \\d{2} \\d{4} \\d{2}:\\d{2}:\\d{2}) (?<host>\\S+) : %ASA-(?<severity>\\d+)-"
                    + "(?<code>\\d+): (?<message>.*)$");
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("MMM dd yyyy HH:mm:ss", Locale.ROOT);
    private static final String IFACE = "[A-Za-z0-9_-]+";
    private static final String IP = "[\\d.]+";
    private static final String HMS = "(?<h>\\d+):(?<m>\\d+):(?<s>\\d+)";

    /** What a message id's parse finds, and what the id means. */
    private record Branch(List<Pattern> patterns, String action, String outcome) {}

    private static Branch branch(String action, String outcome, String... patterns) {
        return new Branch(List.of(patterns).stream().map(Pattern::compile).toList(), action, outcome);
    }

    private static final Branch BUILD = branch("connection-started", null,
            "^Built (?<direction>\\w+) (?<protocol>\\w+) connection (?<connectionId>\\d+) for (?<srcInterface>" + IFACE
                    + "):(?<srcIp>" + IP + ")/(?<srcPort>\\d+) \\((?<srcXlatedIp>" + IP + ")/(?<srcXlatedPort>\\d+)\\) to"
                    + " (?<dstInterface>" + IFACE + "):(?<dstIp>" + IP + ")/(?<dstPort>\\d+) \\((?<dstXlatedIp>" + IP
                    + ")/(?<dstXlatedPort>\\d+)\\)");
    private static final Branch TEARDOWN = branch("connection-finished", null,
            "^Teardown (?<protocol>\\w+) connection (?<connectionId>\\d+) for (?<srcInterface>" + IFACE + "):(?<srcIp>"
                    + IP + ")/(?<srcPort>\\d+) to (?<dstInterface>" + IFACE + "):(?<dstIp>" + IP + ")/(?<dstPort>\\d+)"
                    + " duration " + HMS + " bytes (?<bytes>\\d+)(?: (?<reason>.*))?$");
    private static final Branch XLATE = branch(null, null,
            "^\\w+ dynamic (?<protocol>\\w+) translation from (?<srcInterface>" + IFACE + "):(?<srcIp>" + IP
                    + ")/(?<srcPort>\\d+) to (?<dstInterface>" + IFACE + "):(?<srcXlatedIp>" + IP
                    + ")/(?<srcXlatedPort>\\d+)(?: duration " + HMS + ")?$");
    private static final Branch DENY = branch("denied", "failure",
            "^Deny (?<protocol>\\w+) src (?<srcInterface>" + IFACE + "):(?<srcIp>" + IP + ")/(?<srcPort>\\d+) dst"
                    + " (?<dstInterface>" + IFACE + "):(?<dstIp>" + IP + ")/(?<dstPort>\\d+) by access-group"
                    + " \"(?<acl>[^\"]*)\"",
            "^Deny (?<protocol>\\w+) src (?<srcInterface>" + IFACE + "):(?<srcIp>" + IP + ") dst (?<dstInterface>"
                    + IFACE + "):(?<dstIp>" + IP + ") \\(type (?<icmpType>\\d+), code (?<icmpCode>\\d+)\\) by"
                    + " access-group \"(?<acl>[^\"]*)\"");
    private static final Branch TO_THE_BOX = branch("denied", "failure",
            "^(?<protocol>\\w+) access denied by ACL from (?<srcIp>" + IP + ")/(?<srcPort>\\d+) to (?<dstInterface>"
                    + IFACE + "):(?<dstIp>" + IP + ")/(?<dstPort>\\d+)$");
    private static final Branch VPN_END = branch("vpn-session-ended", null,
            "^Group = (?<vpnGroup>.*?), Username = (?<user>.*?), IP = (?<srcIp>" + IP + "), Session disconnected\\."
                    + " Session Type: (?<sessionType>.*?), Duration: (?<h>\\d+)h:(?<m>\\d+)m:(?<s>\\d+)s, Bytes xmt:"
                    + " (?<bytesXmt>\\d+), Bytes rcv: (?<bytesRcv>\\d+), Reason: (?<reason>.*)$");
    private static final Branch BURST = branch("drop-rate-exceeded", "failure",
            "^\\[ *(?<threatObject>.*?)\\] drop rate-\\d+ exceeded\\. Current burst rate is (?<burstRate>\\d+) per"
                    + " second, max configured rate is (?<burstMax>\\d+); Current average rate is (?<avgRate>\\d+) per"
                    + " second, max configured rate is (?<avgMax>\\d+); Cumulative total count is (?<totalCount>\\d+)$");
    private static final Map<String, Branch> BRANCHES = Map.of(
            "302013", BUILD, "302015", BUILD, "302014", TEARDOWN, "302016", TEARDOWN, "305011", XLATE,
            "305012", XLATE, "106023", DENY, "710003", TO_THE_BOX, "113019", VPN_END, "733100", BURST);
    private static final String[] LEVELS = {
        "emergency", "alert", "critical", "error", "warning", "notification", "informational", "debug"
    };

    /** The site's interface naming convention, in its file's order: the first that matches wins. */
    private volatile List<Zone> zones;

    private record Zone(Pattern pattern, String zone, String category) {}

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return List.of(ZONES);
    }

    @OnScheduled
    public void open(ProcessContext context) throws IOException {
        List<Zone> rows = new ArrayList<>();
        for (CSVRecord row : csv(context.getProperty(ZONES).getValue())) {
            rows.add(new Zone(Pattern.compile(row.get("pattern")), row.get("zone"), row.get("category")));
        }
        zones = rows;
    }

    @Override
    protected void map(String line, Consumer<ObjectNode> out) throws IOException {
        Matcher e = ENVELOPE.matcher(line);
        if (!e.matches()) {
            throw new IOException("not an ASA message: " + line);
        }
        String code = e.group("code");
        String text = e.group("message");
        int pri = Integer.parseInt(e.group("pri"));
        int severity = Integer.parseInt(e.group("severity"));
        ObjectNode doc = NODES.objectNode();
        set(doc, "@timestamp", LocalDateTime.parse(e.group("time"), TIME).toInstant(ZoneOffset.UTC).toString());
        set(doc, "message", text);
        set(doc, "event.dataset", "cisco.asa");
        set(doc, "event.module", "cisco");
        set(doc, "event.kind", "event");
        set(doc, "event.category", "network");
        set(doc, "event.code", code);
        set(doc, "event.severity", NODES.numberNode(severity));
        set(doc, "log.level", LEVELS[Math.min(severity, 7)]);
        set(doc, "log.syslog.priority", NODES.numberNode(pri));
        set(doc, "log.syslog.facility.code", NODES.numberNode(pri / 8));
        set(doc, "observer.vendor", "Cisco");
        set(doc, "observer.product", "ASA");
        set(doc, "observer.type", "firewall");
        set(doc, "observer.name", e.group("host"));
        Branch branch = BRANCHES.get(code);
        String action = null;
        if (branch != null) {
            action = code.equals("305011") ? "translation-built"
                    : code.equals("305012") ? "translation-torn-down" : branch.action();
            set(doc, "event.outcome", branch.outcome());
            Matcher m = branch.patterns().stream().map(p -> p.matcher(text)).filter(Matcher::find).findFirst()
                    .orElse(null);
            if (m != null) {
                fields(doc, m);
            }
        }
        set(doc, "event.action", action == null ? "other" : action);
        for (String side : new String[] {"ingress", "egress"}) {
            String name = text(doc, "observer." + side + ".interface.name");
            Zone zone = name == null ? null
                    : zones.stream().filter(z -> z.pattern().matcher(name).find()).findFirst().orElse(null);
            if (zone != null) {
                set(doc, "observer." + side + ".zone", zone.zone());
                set(doc, "cisco.asa." + (side.equals("ingress") ? "source" : "destination") + "_zone_category",
                        zone.category());
            }
        }
        out.accept(doc);
    }

    /** The ECS name of each text group a branch's parse names. */
    private static final Map<String, String> STRINGS = Map.ofEntries(
            Map.entry("direction", "network.direction"), Map.entry("reason", "event.reason"),
            Map.entry("srcInterface", "observer.ingress.interface.name"),
            Map.entry("dstInterface", "observer.egress.interface.name"), Map.entry("srcIp", "source.ip"),
            Map.entry("srcXlatedIp", "source.nat.ip"), Map.entry("dstIp", "destination.ip"),
            Map.entry("dstXlatedIp", "destination.nat.ip"), Map.entry("acl", "rule.name"),
            Map.entry("user", "user.name"), Map.entry("connectionId", "cisco.asa.connection_id"),
            Map.entry("vpnGroup", "cisco.asa.tunnel_group"), Map.entry("sessionType", "cisco.asa.session_type"),
            Map.entry("threatObject", "cisco.asa.burst.object"));
    /** The ECS name of each number group a branch's parse names. */
    private static final Map<String, String> NUMBERS = Map.ofEntries(
            Map.entry("srcPort", "source.port"), Map.entry("srcXlatedPort", "source.nat.port"),
            Map.entry("dstPort", "destination.port"), Map.entry("dstXlatedPort", "destination.nat.port"),
            Map.entry("bytes", "network.bytes"), Map.entry("bytesRcv", "source.bytes"),
            Map.entry("bytesXmt", "destination.bytes"), Map.entry("icmpType", "cisco.asa.icmp_type"),
            Map.entry("icmpCode", "cisco.asa.icmp_code"), Map.entry("burstRate", "cisco.asa.burst.current_rate"),
            Map.entry("burstMax", "cisco.asa.burst.configured_rate"),
            Map.entry("avgRate", "cisco.asa.burst.avg_rate"),
            Map.entry("avgMax", "cisco.asa.burst.configured_avg_rate"),
            Map.entry("totalCount", "cisco.asa.burst.cumulative_count"));

    /** What a branch's parse found, under its ECS names. */
    private static void fields(ObjectNode doc, Matcher m) {
        Map<String, Integer> names = m.pattern().namedGroups();
        for (String name : names.keySet()) {
            String value = m.group(name);
            if (value == null) {
                continue;
            }
            if (STRINGS.containsKey(name)) {
                set(doc, STRINGS.get(name), value);
            } else if (NUMBERS.containsKey(name)) {
                set(doc, NUMBERS.get(name), NODES.numberNode(Long.parseLong(value)));
            } else if (name.equals("protocol")) {
                set(doc, "network.transport", value.toLowerCase(Locale.ROOT));
            }
        }
        if (names.containsKey("h") && m.group("h") != null) {
            long seconds = Long.parseLong(m.group("h")) * 3600 + Long.parseLong(m.group("m")) * 60
                    + Long.parseLong(m.group("s"));
            set(doc, "event.duration", NODES.numberNode(seconds * 1_000_000_000L));
        }
    }
}
