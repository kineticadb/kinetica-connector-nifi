package com.kinetica.nifi.processors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.processor.Processor;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.PropertyMigrationResult;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.Test;

import com.kinetica.nifi.processors.base.AbstractKineticaProcessor;
import com.kinetica.nifi.processors.base.AbstractPutKineticaProcessor;

/**
 * Tests which properties are evaluated once per run and which per FlowFile: a
 * processor connects to one cluster for its whole run, and processors that
 * take input choose their table per FlowFile.
 */
public class PropertyScopeTest {

    /** A record reader factory whose readers hold no records. */
    public static class EmptyReaderFactory extends org.apache.nifi.controller.AbstractControllerService
            implements org.apache.nifi.serialization.RecordReaderFactory {
        @Override
        public org.apache.nifi.serialization.RecordReader createRecordReader(Map<String, String> variables,
                java.io.InputStream in, long inputLength, org.apache.nifi.logging.ComponentLog logger) {
            final org.apache.nifi.serialization.record.RecordSchema schema =
                    new org.apache.nifi.serialization.SimpleRecordSchema(Collections.emptyList());
            return new org.apache.nifi.serialization.RecordReader() {
                @Override
                public org.apache.nifi.serialization.record.Record nextRecord(boolean coerceTypes, boolean dropUnknownFields) {
                    return null;
                }

                @Override
                public org.apache.nifi.serialization.record.RecordSchema getSchema() {
                    return schema;
                }

                @Override
                public void close() {
                }
            };
        }
    }

    private static PropertyDescriptor descriptor(Class<? extends Processor> processor, String name) {
        List<PropertyDescriptor> descriptors = TestRunners.newTestRunner(processor).getProcessor().getPropertyDescriptors();
        return descriptors.stream().filter(d -> d.getName().equals(name)).findFirst()
                .orElseThrow(() -> new AssertionError(processor.getSimpleName() + " has no '" + name + "'"));
    }

    private static boolean hasProperty(Class<? extends Processor> processor, String name) {
        return TestRunners.newTestRunner(processor).getProcessor().getPropertyDescriptors().stream()
                .anyMatch(d -> d.getName().equals(name));
    }

    private static ExpressionLanguageScope scope(Class<? extends Processor> processor, String name) {
        PropertyDescriptor d = descriptor(processor, name);
        return d.isExpressionLanguageSupported() ? d.getExpressionLanguageScope() : ExpressionLanguageScope.NONE;
    }

    @Test
    public void connectionPropertiesAreEvaluatedOncePerRun() {
        for (Class<? extends Processor> p : List.of(PutKinetica.class, PutKineticaRecord.class,
                GetKineticaToJSON.class, QueryKineticaToCSV.class, ExecuteKineticaSQL.class, ListKineticaTables.class)) {
            assertEquals(p.getSimpleName(), ExpressionLanguageScope.ENVIRONMENT, scope(p, "Server URL"));
            assertEquals(p.getSimpleName(), ExpressionLanguageScope.ENVIRONMENT, scope(p, "Username"));
            assertEquals(p.getSimpleName(), ExpressionLanguageScope.NONE, scope(p, "Connection Pool Size"));
        }
    }

    @Test
    public void tableSettingsAreEvaluatedPerFlowFileOnPutProcessors() {
        for (Class<? extends Processor> p : List.of(PutKinetica.class, PutKineticaFromFile.class,
                PutKineticaFromJSON.class, PutKineticaFromAvro.class)) {
            for (String name : List.of("Table Name", "Collection Name", "Schema", "Avro Schema", "Date Format", "Timezone")) {
                assertEquals(p.getSimpleName() + " " + name, ExpressionLanguageScope.FLOWFILE_ATTRIBUTES, scope(p, name));
            }
            assertEquals(ExpressionLanguageScope.ENVIRONMENT, scope(p, "Batch Size"));
        }
        assertEquals(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES, scope(PutKineticaRecord.class, "Table Name"));
        assertEquals(ExpressionLanguageScope.ENVIRONMENT, scope(PutKineticaRecord.class, "Batch Size"));
    }

    @Test
    public void inputlessProcessorsEvaluateTheirTableOncePerRun() {
        for (Class<? extends Processor> p : List.of(GetKineticaToCSV.class, GetKineticaToJSON.class, GetKineticaToAvro.class)) {
            assertEquals(ExpressionLanguageScope.ENVIRONMENT, scope(p, "Table Name"));
            assertEquals(ExpressionLanguageScope.ENVIRONMENT, scope(p, "Table Monitor URL"));
        }
        assertEquals(ExpressionLanguageScope.ENVIRONMENT, scope(ListKineticaTables.class, "Table Name Pattern"));
    }

    @Test
    public void queryTextIsEvaluatedPerFlowFile() {
        assertEquals(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES, scope(QueryKineticaToCSV.class, "SQL Query"));
        assertEquals(ExpressionLanguageScope.ENVIRONMENT, scope(QueryKineticaToCSV.class, "Page Size"));
        assertEquals(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES, scope(ExecuteKineticaSQL.class, "SQL Statement"));
    }

    @Test
    public void queryProcessorsHaveNoTableName() {
        for (Class<? extends Processor> p : List.of(QueryKineticaToCSV.class, QueryKineticaToJSON.class, QueryKineticaToAvro.class)) {
            assertFalse(p.getSimpleName(), hasProperty(p, "Table Name"));
        }
    }

    @Test
    public void savedQueryTableNameIsRemoved() {
        TestRunner runner = TestRunners.newTestRunner(QueryKineticaToCSV.class);
        runner.setProperty(AbstractKineticaProcessor.PROP_SERVER, "http://localhost:9191");
        runner.setProperty("SQL Query", "SELECT * FROM t");
        runner.setProperty("Table Name", "t");
        runner.assertNotValid();

        PropertyMigrationResult result = runner.migrateProperties();

        assertTrue(result.getPropertiesRemoved().contains("Table Name"));
        runner.assertValid();
    }

    @Test
    public void putTableNameIsEvaluatedAgainstEachFlowFile() {
        // An invalid name is refused before any server call, so the FlowFile
        // that carries it fails and the one beside it is unaffected by it
        TestRunner runner = TestRunners.newTestRunner(PutKineticaFromJSON.class);
        runner.setProperty(AbstractKineticaProcessor.PROP_SERVER, "http://localhost:9191");
        runner.setProperty(AbstractPutKineticaProcessor.PROP_TABLE, "${target.table}");
        runner.enqueue("[]", Map.of("target.table", "not a table!"));
        runner.enqueue("[]", Map.of("target.table", "1bad"));

        runner.run(2, true, false);

        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_FAILURE, 2);
    }

    @Test
    public void putKineticaRecordTableNameIsEvaluatedAgainstEachFlowFile() throws Exception {
        TestRunner runner = TestRunners.newTestRunner(PutKineticaRecord.class);
        EmptyReaderFactory reader = new EmptyReaderFactory();
        runner.addControllerService("reader", reader);
        runner.enableControllerService(reader);
        runner.setProperty(PutKineticaRecord.RECORD_READER, "reader");
        runner.setProperty(AbstractKineticaProcessor.PROP_SERVER, "http://localhost:9191");
        runner.setProperty(AbstractKineticaProcessor.PROP_TABLE, "${target.table}");
        runner.enqueue("", Map.of("target.table", "not a table!"));

        runner.run(1, true, false);

        runner.assertAllFlowFilesTransferred(PutKineticaRecord.REL_FAILURE, 1);
        MockFlowFile out = runner.getFlowFilesForRelationship(PutKineticaRecord.REL_FAILURE).get(0);
        out.assertAttributeEquals("kinetica.table.name", "not a table!");
        assertTrue(out.getAttribute("kinetica.error").contains("Invalid table name"));
        assertEquals(Collections.emptyList(), runner.getFlowFilesForRelationship(PutKineticaRecord.REL_SUCCESS));
    }
}
