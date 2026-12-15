package io.tohaku.cdc.converters;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CardIssuingCountryConverterTest {

    private static final String FULL = "{\"card\": {\"card_issuer\": \"Fictional Bank\", \"card_network\": \"Visa\","
            + " \"card_issuing_country\": \"Viet Nam\", \"card_issuing_country_code\": \"VN\","
            + " \"last4\": \"4242\", \"card_isin\": \"424242\", \"card_exp_month\": \"12\", \"card_exp_year\": \"2031\"}}";

    @BeforeEach
    void reset() {
        CardIssuingCountryConverter.resetCounter();
    }

    @Test
    void validJsonYieldsCode() {
        assertEquals("VN", CardIssuingCountryConverter.convert(FULL));
        assertEquals(0, CardIssuingCountryConverter.malformedCount());
    }

    @Test
    void missingCardOrKeyYieldsNullWithoutCounting() {
        assertNull(CardIssuingCountryConverter.convert("{}"));
        assertNull(CardIssuingCountryConverter.convert("{\"wallet\": {\"x\": 1}}"));
        assertNull(CardIssuingCountryConverter.convert("{\"card\": {\"last4\": \"4242\"}}"));
        assertNull(CardIssuingCountryConverter.convert("{\"card\": {\"card_issuing_country_code\": null}}"));
        assertNull(CardIssuingCountryConverter.convert(null));
        assertEquals(0, CardIssuingCountryConverter.malformedCount());
    }

    @Test
    void brokenJsonYieldsNullAndCounts() {
        assertNull(CardIssuingCountryConverter.convert("{\"card\": {\"card_issuing"));
        assertNull(CardIssuingCountryConverter.convert("not json 4242"));
        assertEquals(2, CardIssuingCountryConverter.malformedCount());
    }

    @Test
    void nonCountryValuesAreRejectedAndCounted() {
        // A code path that carried anything but two letters must not leak through.
        assertNull(CardIssuingCountryConverter.convert("{\"card\": {\"card_issuing_country_code\": \"4242424242424242\"}}"));
        assertNull(CardIssuingCountryConverter.convert("{\"card\": {\"card_issuing_country_code\": \"vn\"}}"));
        assertNull(CardIssuingCountryConverter.convert("{\"card\": {\"card_issuing_country_code\": {\"last4\": \"4242\"}}}"));
        assertEquals(3, CardIssuingCountryConverter.malformedCount());
    }

    @Test
    void unavailableValuePassesThrough() {
        assertEquals("__debezium_unavailable_value", CardIssuingCountryConverter.convert("__debezium_unavailable_value"));
        assertEquals(0, CardIssuingCountryConverter.malformedCount());
    }

    @Test
    void otherKeysNeverAppearInOutput() {
        String out = CardIssuingCountryConverter.convert(FULL);
        for (String secret : List.of("4242", "424242", "last4", "card_isin", "card_exp", "2031", "Fictional Bank", "Viet Nam")) {
            assertFalse(out.contains(secret), secret);
        }
        assertEquals(2, out.length());
        // Even when the target key is absent, nothing from the document is echoed.
        assertNull(CardIssuingCountryConverter.convert(FULL.replace("card_issuing_country_code", "other")));
    }

    @Test
    void registersOnlyForPaymentAttemptPaymentMethodData() {
        assertTrue(registered("public.payment_attempt", "payment_method_data"));
        assertFalse(registered("public.payment_attempt", "straight_through_algorithm"));
        assertFalse(registered("public.payment_intent", "payment_method_data"));
    }

    @Test
    void registeredFunctionConvertsValues() {
        List<Function<Object, Object>> fns = new ArrayList<>();
        var registration = new CustomConverter.ConverterRegistration<SchemaBuilder>() {
            @Override
            @SuppressWarnings("unchecked")
            public void register(SchemaBuilder schema, CustomConverter.Converter converter) {
                assertTrue(schema.isOptional());
                fns.add(converter::convert);
            }
        };
        new CardIssuingCountryConverter().converterFor(column("public.payment_attempt", "payment_method_data"), registration);
        assertEquals(1, fns.size());
        assertEquals("VN", fns.get(0).apply(FULL));
    }

    private static boolean registered(String table, String name) {
        boolean[] hit = {false};
        var registration = new CustomConverter.ConverterRegistration<SchemaBuilder>() {
            @Override
            public void register(SchemaBuilder schema, CustomConverter.Converter converter) {
                hit[0] = true;
            }
        };
        new CardIssuingCountryConverter().converterFor(column(table, name), registration);
        return hit[0];
    }

    private static RelationalColumn column(String table, String name) {
        return (RelationalColumn) Proxy.newProxyInstance(
                RelationalColumn.class.getClassLoader(),
                new Class<?>[] {RelationalColumn.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "dataCollection" -> table;
                    case "name" -> name;
                    case "typeName" -> "jsonb";
                    default -> null;
                });
    }
}
