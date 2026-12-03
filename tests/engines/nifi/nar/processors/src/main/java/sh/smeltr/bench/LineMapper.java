package sh.smeltr.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.Validator;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;

/**
 * A processor that maps a flowfile of lines, a record each, to a flowfile of lines of ECS JSON. A pipeline whose
 * documents take no one schema, or whose records are text, reads each line itself rather than through a record reader.
 */
public abstract class LineMapper extends AbstractProcessor {
    static final Relationship SUCCESS = new Relationship.Builder().name("success").build();
    static final Relationship FAILURE = new Relationship.Builder().name("failure").build();

    static final ObjectMapper JSON = new ObjectMapper();
    static final JsonNodeFactory NODES = JsonNodeFactory.instance;

    /** Hands {@code out} each document {@code line} makes: none for a record the pipeline drops. */
    protected abstract void map(String line, Consumer<ObjectNode> out) throws IOException;

    @Override
    public Set<Relationship> getRelationships() {
        return Set.of(SUCCESS, FAILURE);
    }

    @Override
    public void onTrigger(ProcessContext context, ProcessSession session) throws ProcessException {
        FlowFile in = session.get();
        if (in == null) {
            return;
        }
        FlowFile out = session.create(in);
        try (BufferedReader lines = new BufferedReader(new InputStreamReader(session.read(in), StandardCharsets.UTF_8));
                Writer writer = new BufferedWriter(new OutputStreamWriter(session.write(out), StandardCharsets.UTF_8))) {
            Consumer<ObjectNode> write = doc -> {
                try {
                    writer.write(JSON.writeValueAsString(doc));
                    writer.write('\n');
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            };
            String line;
            while ((line = lines.readLine()) != null) {
                if (!line.isEmpty()) {
                    map(line, write);
                }
            }
        } catch (Exception e) {
            getLogger().error("Could not map {}", in, e);
            session.remove(out);
            session.transfer(in, FAILURE);
            return;
        }
        session.transfer(session.putAttribute(out, CoreAttributes.MIME_TYPE.key(), "application/json"), SUCCESS);
        session.remove(in);
    }

    /** The field at dotted {@code path} of {@code e}, or null where it is missing or null. */
    static JsonNode get(JsonNode e, String path) {
        JsonNode at = e.at("/" + path.replace('.', '/'));
        return at.isMissingNode() || at.isNull() ? null : at;
    }

    static String text(JsonNode e, String path) {
        JsonNode at = get(e, path);
        return at != null && at.isTextual() ? at.asText() : null;
    }

    /** {@code s} as JSON text, or null for null. */
    static JsonNode text(String s) {
        return s == null ? null : NODES.textNode(s);
    }

    /** Sets the field at dotted {@code path} of {@code doc}, making the objects on the way; null sets nothing. */
    static void set(ObjectNode doc, String path, JsonNode value) {
        if (value == null) {
            return;
        }
        String[] parts = path.split("\\.");
        ObjectNode at = doc;
        for (int i = 0; i < parts.length - 1; i++) {
            at = at.has(parts[i]) ? (ObjectNode) at.get(parts[i]) : at.putObject(parts[i]);
        }
        at.set(parts[parts.length - 1], value);
    }

    static void set(ObjectNode doc, String path, String value) {
        set(doc, path, text(value));
    }

    /** A required property naming a file the processor reads when it starts. */
    static PropertyDescriptor file(String name) {
        return new PropertyDescriptor.Builder().name(name).required(true).addValidator(Validator.VALID).build();
    }

    /** The rows of the CSV file at {@code path}, each by its header's column names. */
    static List<CSVRecord> csv(String path) throws IOException {
        try (var in = Files.newBufferedReader(Path.of(path), StandardCharsets.UTF_8)) {
            return CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build().parse(in).getRecords();
        }
    }

    /** The value at {@code path} in a MaxMind record, as JSON. */
    static JsonNode value(Map<?, ?> record, String... path) {
        Object at = record;
        for (String key : path) {
            if (!(at instanceof Map<?, ?> map)) {
                return null;
            }
            at = map.get(key);
        }
        return at == null ? null : JSON.valueToTree(at);
    }
}
