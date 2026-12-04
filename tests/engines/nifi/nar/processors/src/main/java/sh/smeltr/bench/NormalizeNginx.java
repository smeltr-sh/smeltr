package sh.smeltr.bench;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.maxmind.db.CHMCache;
import com.maxmind.db.Reader;
import java.io.File;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.processor.ProcessContext;

/** tests/reference/nginx.rs's mapping of nginx's combined access log to ECS, and the client's location. */
@Tags({"nginx", "access log", "ecs", "geoip"})
@CapabilityDescription("Maps nginx's combined access log lines to ECS, with the client's location from a GeoIP database.")
public class NormalizeNginx extends LineMapper {
    static final PropertyDescriptor GEOIP = file("GeoIP Database");

    /** The combined format: `client - user [time] "method target HTTP/version" status bytes "referrer" "agent"`. */
    private static final Pattern COMBINED = Pattern.compile(
            "^(\\S+) - (\\S+) \\[([^\\]]+)\\] \"(\\S+) (\\S+) HTTP/([^\"]+)\" (\\d+) (\\d+) \"([^\"]*)\" \"([^\"]*)\"$");
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("dd/MMM/yyyy:HH:mm:ss Z", Locale.ROOT);

    private volatile Reader geoip;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return List.of(GEOIP);
    }

    @OnScheduled
    public void open(ProcessContext context) throws IOException {
        geoip = new Reader(new File(context.getProperty(GEOIP).getValue()), new CHMCache());
    }

    @OnStopped
    public void close() throws IOException {
        if (geoip != null) {
            geoip.close();
        }
    }

    @Override
    protected void map(String line, Consumer<ObjectNode> out) throws IOException {
        Matcher m = COMBINED.matcher(line);
        if (!m.matches()) {
            throw new IOException("not nginx's combined format: " + line);
        }
        ObjectNode doc = NODES.objectNode();
        set(doc, "@timestamp", OffsetDateTime.parse(m.group(3), TIME).toInstant().toString());
        String client = m.group(1);
        set(doc, "source.ip", client);
        // nginx writes `-` for a field it has no value for.
        if (!m.group(2).equals("-")) {
            set(doc, "user.name", m.group(2));
        }
        set(doc, "http.request.method", m.group(4));
        String target = m.group(5);
        int query = target.indexOf('?');
        set(doc, "url.path", query < 0 ? target : target.substring(0, query));
        if (query >= 0) {
            int end = target.indexOf('?', query + 1);
            set(doc, "url.query", target.substring(query + 1, end < 0 ? target.length() : end));
        }
        set(doc, "http.version", m.group(6));
        long status = Long.parseLong(m.group(7));
        set(doc, "http.response.status_code", NODES.numberNode(status));
        set(doc, "http.response.body.bytes", NODES.numberNode(Long.parseLong(m.group(8))));
        if (!m.group(9).equals("-")) {
            set(doc, "http.request.referrer", m.group(9));
        }
        set(doc, "user_agent.original", m.group(10));
        set(doc, "event.category", "web");
        set(doc, "event.outcome", status >= 400 ? "failure" : "success");
        // An address literal, which names no host to look up; an IPv6 address an IPv4 database cannot hold.
        InetAddress address = InetAddress.getByName(client);
        boolean held = geoip.getMetadata().getIpVersion() == 6 || address instanceof Inet4Address;
        Map<?, ?> city = held ? geoip.get(address, Map.class) : null;
        if (city != null) {
            set(doc, "source.geo.country_iso_code", value(city, "country", "iso_code"));
            set(doc, "source.geo.city_name", value(city, "city", "names", "en"));
            set(doc, "source.geo.location.lat", value(city, "location", "latitude"));
            set(doc, "source.geo.location.lon", value(city, "location", "longitude"));
        }
        out.accept(doc);
    }
}
