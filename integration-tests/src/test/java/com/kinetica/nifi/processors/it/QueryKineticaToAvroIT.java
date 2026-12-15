package com.kinetica.nifi.processors.it;

import com.gpudb.ColumnProperty;
import com.gpudb.GPUdbException;
import com.gpudb.Record;
import com.gpudb.Type;
import com.kinetica.nifi.processors.QueryKineticaToAvro;
import com.kinetica.nifi.processors.base.AbstractQueryKineticaProcessor;

import org.apache.avro.Schema;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumReader;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for QueryKineticaToAvro processor.
 *
 * <p>Tests require a running Kinetica instance.
 * Configure via: {@code -Dkinetica.url=http://host:9191}
 */
@DisplayName("QueryKineticaToAvro Integration Tests")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class QueryKineticaToAvroIT extends AbstractKineticaIT {

    private TestRunner runner;
    private String testTableName;

    @BeforeEach
    void setUpRunner() throws GPUdbException {
        runner = TestRunners.newTestRunner(QueryKineticaToAvro.class);
        testTableName = generateTestTableName();
    }

    @Nested
    @DisplayName("Basic Query Tests")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class BasicQueryTests {

        @Test
        @DisplayName("Should export query results to Avro container format")
        void testAvroContainerOutput() throws Exception {
            // Create and populate test table
            createSimpleTestTable(testTableName);
            populateSimpleTestTable(testTableName, 50);

            // Configure processor
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "true");

            // Run
            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            // Get the output FlowFile
            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);

            // Verify attributes
            flowFile.assertAttributeEquals("mime.type", "application/avro-binary");
            flowFile.assertAttributeEquals("record.count", "50");
            flowFile.assertAttributeExists("avro.schema");

            // Parse Avro content and verify
            byte[] content = flowFile.toByteArray();
            List<GenericRecord> records = parseAvroContent(content);
            assertThat(records).hasSize(50);
        }

        @Test
        @DisplayName("Should export query results to raw Avro binary")
        void testRawAvroBinaryOutput() throws Exception {
            // Create and populate test table
            createSimpleTestTable(testTableName);
            populateSimpleTestTable(testTableName, 30);

            // Configure processor
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "false");

            // Run
            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            // Get the output FlowFile
            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);

            // Verify attributes
            flowFile.assertAttributeEquals("mime.type", "application/avro-binary");
            flowFile.assertAttributeEquals("record.count", "30");

            // Raw binary doesn't include schema in file, but schema attribute should exist
            flowFile.assertAttributeExists("avro.schema");
        }

        @Test
        @DisplayName("Should handle empty result set")
        void testEmptyResultSet() throws Exception {
            // Create empty test table
            createSimpleTestTable(testTableName);

            // Configure processor
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "true");

            // Run
            runner.run();

            // Verify success with 0 records
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);
            flowFile.assertAttributeEquals("record.count", "0");
        }
    }

    @Nested
    @DisplayName("Data Type Tests")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class DataTypeTests {

        @Test
        @DisplayName("Should correctly map Kinetica types to Avro")
        void testTypeMapping() throws Exception {
            // Create table with various types
            Type type = new Type(
                    new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                    new Type.Column("int_val", Integer.class),
                    new Type.Column("long_val", Long.class),
                    new Type.Column("float_val", Float.class),
                    new Type.Column("double_val", Double.class),
                    new Type.Column("string_val", String.class)
            );
            createTestTable(testTableName, type);

            // Insert test data
            insertTypedRecord(testTableName, type, 1L, 42, 9999999999L, 3.14f, 2.71828, "test");

            // Configure processor
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "true");

            // Run
            runner.run();

            // Verify
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);

            // Parse and verify Avro content
            byte[] content = flowFile.toByteArray();
            List<GenericRecord> records = parseAvroContent(content);
            assertThat(records).hasSize(1);

            GenericRecord record = records.get(0);
            assertThat(record.get("id")).isEqualTo(1L);
            assertThat(record.get("int_val")).isEqualTo(42);
            assertThat(record.get("string_val").toString()).isEqualTo("test");
        }

        @Test
        @DisplayName("Should handle nullable columns")
        void testNullableColumns() throws Exception {
            // Create table with nullable columns
            Type type = new Type(
                    new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                    new Type.Column("nullable_val", Double.class, ColumnProperty.NULLABLE)
            );
            createTestTable(testTableName, type);

            // Insert with null value
            insertNullableRecord(testTableName, type, 1L, null);
            insertNullableRecord(testTableName, type, 2L, 99.5);

            // Configure processor
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName + " ORDER BY id");
            runner.setProperty("Include Schema", "true");

            // Run
            runner.run();

            // Verify
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);

            byte[] content = flowFile.toByteArray();
            List<GenericRecord> records = parseAvroContent(content);
            assertThat(records).hasSize(2);
        }
    }

    @Nested
    @DisplayName("Performance Tests")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class PerformanceTests {

        @Test
        @DisplayName("Should handle large result sets with pagination")
        void testLargeResultSetPagination() throws Exception {
            // Create and populate large table
            int recordCount = 50000;
            createSimpleTestTable(testTableName);
            populateSimpleTestTable(testTableName, recordCount);

            // Configure processor with pagination
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "true");
            runner.setProperty("Page Size", "5000");
            runner.setProperty("Use Streaming Mode", "false");

            // Time the export
            long startTime = System.currentTimeMillis();
            runner.run();
            long duration = System.currentTimeMillis() - startTime;

            // Verify
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);
            flowFile.assertAttributeEquals("record.count", String.valueOf(recordCount));

            // Log performance
            double recordsPerSecond = recordCount / (duration / 1000.0);
            logger.info("Exported {} records to Avro (pagination) in {}ms ({} records/sec)",
                    recordCount, duration, String.format("%.2f", recordsPerSecond));
        }

        @Test
        @DisplayName("Should handle large result sets with streaming mode")
        void testLargeResultSetStreaming() throws Exception {
            // Create and populate large table
            int recordCount = 50000;
            createSimpleTestTable(testTableName);
            populateSimpleTestTable(testTableName, recordCount);

            // Configure processor with streaming
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "true");
            runner.setProperty("Page Size", "5000");
            runner.setProperty("Use Streaming Mode", "true");

            // Time the export
            long startTime = System.currentTimeMillis();
            runner.run();
            long duration = System.currentTimeMillis() - startTime;

            // Verify
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);
            flowFile.assertAttributeEquals("record.count", String.valueOf(recordCount));

            // Log performance
            double recordsPerSecond = recordCount / (duration / 1000.0);
            logger.info("Exported {} records to Avro (streaming) in {}ms ({} records/sec)",
                    recordCount, duration, String.format("%.2f", recordsPerSecond));
        }
    }

    @Nested
    @DisplayName("Avro Namespace Tests")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class AvroNamespaceTests {

        @Test
        @DisplayName("Should use custom Avro namespace")
        void testCustomNamespace() throws Exception {
            // Create and populate test table
            createSimpleTestTable(testTableName);
            populateSimpleTestTable(testTableName, 10);

            // Configure processor with custom namespace
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "true");
            runner.setProperty("Avro Namespace", "com.mycompany.custom");

            // Run
            runner.run();

            // Verify
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);

            // Verify the schema has the custom namespace
            String schemaJson = flowFile.getAttribute("avro.schema");
            assertThat(schemaJson).contains("com.mycompany.custom");
        }
    }

    @Nested
    @DisplayName("Max Records Tests")
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class MaxRecordsTests {

        @Test
        @DisplayName("Should respect max records limit")
        void testMaxRecordsLimit() throws Exception {
            // Create and populate test table with 100 records
            createSimpleTestTable(testTableName);
            populateSimpleTestTable(testTableName, 100);

            // Configure processor with max 25 records
            configureKineticaConnection(runner, testTableName);
            runner.setProperty("SQL Query", "SELECT * FROM " + testTableName);
            runner.setProperty("Include Schema", "true");
            runner.setProperty("Max Records", "25");

            // Run
            runner.run();

            // Verify only 25 records returned
            runner.assertAllFlowFilesTransferred(AbstractQueryKineticaProcessor.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    AbstractQueryKineticaProcessor.REL_SUCCESS).get(0);
            flowFile.assertAttributeEquals("record.count", "25");
        }
    }

    // ========== Helper Methods ==========

    /**
     * Populates the simple test table with data.
     */
    private void populateSimpleTestTable(String tableName, int recordCount) throws GPUdbException {
        Type type = Type.fromTable(gpudb, tableName);

        List<Record> records = new ArrayList<>();
        long baseTimestamp = System.currentTimeMillis();

        for (int i = 0; i < recordCount; i++) {
            Record record = type.newInstance();
            record.put("id", (long) i);
            record.put("name", "name_" + i);
            record.put("value", i * 1.5);
            record.put("timestamp", baseTimestamp + i * 1000);
            records.add(record);
        }

        gpudb.insertRecords(tableName, records, null);
        logger.info("Populated test table {} with {} records", tableName, recordCount);
    }

    /**
     * Inserts a typed record into the table.
     */
    private void insertTypedRecord(String tableName, Type type,
                                   Long id, Integer intVal, Long longVal,
                                   Float floatVal, Double doubleVal, String stringVal)
            throws GPUdbException {
        Record record = type.newInstance();
        record.put("id", id);
        record.put("int_val", intVal);
        record.put("long_val", longVal);
        record.put("float_val", floatVal);
        record.put("double_val", doubleVal);
        record.put("string_val", stringVal);

        gpudb.insertRecords(tableName, List.of(record), null);
    }

    /**
     * Inserts a record with nullable column.
     */
    private void insertNullableRecord(String tableName, Type type, Long id, Double nullableVal)
            throws GPUdbException {
        Record record = type.newInstance();
        record.put("id", id);
        record.put("nullable_val", nullableVal);

        gpudb.insertRecords(tableName, List.of(record), null);
    }

    /**
     * Parses Avro container content into GenericRecords.
     */
    private List<GenericRecord> parseAvroContent(byte[] content) throws IOException {
        List<GenericRecord> records = new ArrayList<>();

        DatumReader<GenericRecord> datumReader = new GenericDatumReader<>();
        try (DataFileReader<GenericRecord> dataFileReader =
                     new DataFileReader<>(new SeekableByteArrayInput(content), datumReader)) {
            while (dataFileReader.hasNext()) {
                records.add(dataFileReader.next());
            }
        }

        return records;
    }
}
