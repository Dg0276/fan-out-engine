package com.fanout.transformation;

import com.fanout.model.CanonicalRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Transforms a {@link CanonicalRecord} into XML format for the MQ sink.
 *
 * <p>Output format:</p>
 * <pre>
 * &lt;Record&gt;
 *   &lt;id&gt;REC001&lt;/id&gt;
 *   &lt;timestamp&gt;2024-01-15T10:00:00Z&lt;/timestamp&gt;
 *   &lt;payload&gt;
 *     &lt;entry key="name"&gt;Alice&lt;/entry&gt;
 *     &lt;entry key="age"&gt;30&lt;/entry&gt;
 *   &lt;/payload&gt;
 * &lt;/Record&gt;
 * </pre>
 *
 * <p>Uses manual XML string building for full control over the output format
 * and to avoid JAXB annotation overhead on the lightweight canonical model.</p>
 */
public class MqTransformer implements TransformationStrategy {

    private static final Logger logger = LoggerFactory.getLogger(MqTransformer.class);

    /** {@inheritDoc} */
    @Override
    public String getSinkType() {
        return "mq";
    }

    /**
     * Serializes the record to an XML byte array.
     *
     * @param record the canonical record to serialize
     * @return XML-encoded bytes
     * @throws Exception if serialization fails
     */
    @Override
    public byte[] transform(CanonicalRecord record) throws Exception {
        StringBuilder xml = new StringBuilder();
        xml.append("<Record>");
        xml.append("<id>").append(escapeXml(record.getId())).append("</id>");
        xml.append("<timestamp>").append(escapeXml(record.getTimestamp())).append("</timestamp>");
        xml.append("<payload>");

        if (record.getPayload() != null) {
            for (Map.Entry<String, Object> entry : record.getPayload().entrySet()) {
                xml.append("<entry key=\"").append(escapeXml(entry.getKey())).append("\">")
                        .append(escapeXml(String.valueOf(entry.getValue())))
                        .append("</entry>");
            }
        }

        xml.append("</payload>");
        xml.append("</Record>");

        byte[] result = xml.toString().getBytes(StandardCharsets.UTF_8);
        logger.trace("MQ transform for record {}: {} bytes", record.getId(), result.length);
        return result;
    }

    /**
     * Escapes XML special characters in the given string.
     *
     * @param value the raw string value
     * @return XML-safe string with special characters escaped
     */
    private String escapeXml(String value) {
        if (value == null) return "";
        return value.replace("&", "&amp;")
                     .replace("<", "&lt;")
                     .replace(">", "&gt;")
                     .replace("\"", "&quot;")
                     .replace("'", "&apos;");
    }
}
