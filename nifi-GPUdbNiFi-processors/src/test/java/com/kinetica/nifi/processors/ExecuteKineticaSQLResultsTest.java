package com.kinetica.nifi.processors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import org.apache.nifi.components.PropertyDescriptor;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gpudb.Record;
import com.gpudb.Type;
import com.gpudb.protocol.ExecuteSqlResponse;
import com.kinetica.nifi.processors.base.AbstractKineticaProcessor;

/**
 * Tests the JSON ExecuteKineticaSQL writes with 'Return Results as JSON', and
 * the connection properties it offers.
 */
public class ExecuteKineticaSQLResultsTest {

    private static final Type TYPE = new Type(
            new Type.Column("region", String.class),
            new Type.Column("total", Double.class),
            new Type.Column("note", String.class, "nullable"),
            new Type.Column("raw", ByteBuffer.class));

    private static Record row(String region, double total, String note, String raw) {
        Record record = TYPE.newInstance();
        record.put("region", region);
        record.put("total", total);
        record.put("note", note);
        record.put("raw", ByteBuffer.wrap(raw.getBytes(StandardCharsets.UTF_8)));
        return record;
    }

    @Test
    public void resultsJsonHoldsTheRows() throws Exception {
        ExecuteSqlResponse response = new ExecuteSqlResponse()
                .setCountAffected(0)
                .setTotalNumberOfRecords(5)
                .setHasMoreRecords(true)
                .setData(Arrays.asList(row("east", 1250.5, "first", "ab"), row("west", 980.0, null, "c")))
                .setInfo(Collections.singletonMap("count", "5"));

        JsonNode json = new ObjectMapper().readTree(ExecuteKineticaSQL.buildResultsJson(response));

        assertEquals(0, json.get("countAffected").asLong());
        assertEquals(5, json.get("totalRecords").asLong());
        assertTrue(json.get("hasMoreRecords").asBoolean());
        assertEquals("5", json.get("info").get("count").asText());

        JsonNode records = json.get("records");
        assertEquals(2, records.size());
        assertEquals("east", records.get(0).get("region").asText());
        assertEquals(1250.5, records.get(0).get("total").asDouble(), 0.0);
        assertEquals("YWI=", records.get(0).get("raw").asText());
        assertTrue(records.get(1).get("note").isNull());
        // Column order follows the result's type
        assertEquals(Arrays.asList("region", "total", "note", "raw"),
                iteratorToList(records.get(0).fieldNames()));
    }

    @Test
    public void resultsJsonWithoutRowsHasEmptyRecordsAndInfo() throws Exception {
        ExecuteSqlResponse response = new ExecuteSqlResponse().setCountAffected(3);

        JsonNode json = new ObjectMapper().readTree(ExecuteKineticaSQL.buildResultsJson(response));

        assertEquals(3, json.get("countAffected").asLong());
        assertFalse(json.get("hasMoreRecords").asBoolean());
        assertEquals(0, json.get("records").size());
        assertEquals(0, json.get("info").size());
    }

    @Test
    public void offersAutoDiscoveryAndFailoverProperties() {
        java.util.List<PropertyDescriptor> descriptors =
                org.apache.nifi.util.TestRunners.newTestRunner(ExecuteKineticaSQL.class)
                        .getProcessor().getPropertyDescriptors();
        assertTrue(descriptors.contains(AbstractKineticaProcessor.PROP_DISABLE_AUTO_DISCOVERY));
        assertTrue(descriptors.contains(AbstractKineticaProcessor.PROP_DISABLE_FAILOVER));
    }

    private static java.util.List<String> iteratorToList(java.util.Iterator<String> it) {
        java.util.List<String> list = new java.util.ArrayList<>();
        it.forEachRemaining(list::add);
        return list;
    }
}
