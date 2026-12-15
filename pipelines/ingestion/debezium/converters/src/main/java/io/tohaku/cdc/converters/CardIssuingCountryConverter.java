package io.tohaku.cdc.converters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.lang.management.ManagementFactory;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import javax.management.ObjectName;
import org.apache.kafka.connect.data.SchemaBuilder;

/**
 * Reduces {@code public.payment_attempt.payment_method_data} (JSONB) to one scalar:
 * {@code card.card_issuing_country_code} (ISO 3166-1 alpha-2) or NULL. Every other key
 * (last4, card_isin, card_exp_*, ...) is dropped inside the Connect worker and never reaches Kafka
 * (docs/decisions/014). Allow-list by construction: only one path is read, and the output must be
 * exactly two letters.
 */
public class CardIssuingCountryConverter
        implements CustomConverter<SchemaBuilder, RelationalColumn>, CardIssuingCountryConverterMBean {

    /** Debezium placeholder for an unchanged TOASTed value; passed through so the flatten step can stop the run. */
    static final String UNAVAILABLE = "__debezium_unavailable_value";

    private static final String TABLE = "public.payment_attempt";
    private static final String COLUMN = "payment_method_data";
    private static final Pattern COUNTRY = Pattern.compile("[A-Z]{2}");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    // Process-wide: Connect may create several converter instances (one per task).
    private static final AtomicLong MALFORMED = new AtomicLong();

    @Override
    public void configure(Properties props) {
        try {
            var server = ManagementFactory.getPlatformMBeanServer();
            var name = new ObjectName("io.tohaku.cdc:type=CardIssuingCountryConverter");
            if (!server.isRegistered(name)) {
                server.registerMBean(this, name);
            }
        } catch (Exception e) {
            // Metrics are best effort; the counter stays readable through malformedCount().
        }
    }

    @Override
    public void converterFor(RelationalColumn column, ConverterRegistration<SchemaBuilder> registration) {
        // Defense in depth: the connector `selector` should already restrict this, but never convert any other column.
        if (!TABLE.equals(column.dataCollection()) || !COLUMN.equals(column.name())) {
            return;
        }
        registration.register(SchemaBuilder.string().optional(), value -> convert(value));
    }

    static String convert(Object value) {
        if (value == null) {
            return null;
        }
        String text = value.toString();
        if (UNAVAILABLE.equals(text)) {
            return text;
        }
        try {
            JsonNode code = MAPPER.readTree(text).path("card").path("card_issuing_country_code");
            if (code.isMissingNode() || code.isNull()) {
                return null;
            }
            if (code.isTextual() && COUNTRY.matcher(code.asText()).matches()) {
                return code.asText();
            }
        } catch (Exception e) {
            // fall through to the malformed counter
        }
        MALFORMED.incrementAndGet();
        return null;
    }

    public static long malformedCount() {
        return MALFORMED.get();
    }

    static void resetCounter() {
        MALFORMED.set(0);
    }

    @Override
    public long getMalformedCount() {
        return MALFORMED.get();
    }
}
