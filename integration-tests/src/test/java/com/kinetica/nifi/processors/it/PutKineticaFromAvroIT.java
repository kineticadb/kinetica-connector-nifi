package com.kinetica.nifi.processors.it;

import com.gpudb.ColumnProperty;
import com.gpudb.GPUdbException;
import com.gpudb.Record;
import com.gpudb.Type;
import com.gpudb.protocol.GetRecordsResponse;
import com.kinetica.nifi.processors.PutKineticaFromAvro;
import com.kinetica.nifi.processors.base.AbstractPutKineticaProcessor;

import org.apache.avro.Schema;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumWriter;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.ByteArrayOutputStream;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for PutKineticaFromAvro processor.
 *
 * <p>Tests require a running Kinetica instance.
 * Configure via: {@code -Dkinetica.url=http://host:9191}
 */
@DisplayName("PutKineticaFromAvro Integration Tests")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PutKineticaFromAvroIT extends AbstractKineticaIT {

    private TestRunner runner;
    private String testTableName;

    @BeforeEach
    void setUpRunner() throws GPUdbException {
        runner = TestRunners.newTestRunner(PutKineticaFromAvro.class);
        testTableName = generateTestTableName();
    }

    @Test
    @DisplayName("Should ingest Avro container file")
    void testAvroContainerFile() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor
        configureKineticaConnection(runner, testTableName);

        // Create Avro content
        byte[] avroContent = generateTestAvroData(100);

        // Enqueue and run
        runner.enqueue(avroContent);
        runner.run();

        // Verify success
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 100);
    }

    @Test
    @DisplayName("Should handle empty Avro file")
    void testEmptyAvroFile() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor
        configureKineticaConnection(runner, testTableName);

        // Empty Avro (0 records)
        byte[] avroContent = generateTestAvroData(0);

        runner.enqueue(avroContent);
        runner.run();

        // Should succeed with 0 records
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 0);
    }

    @Test
    @DisplayName("Should handle various Avro data types")
    void testVariousDataTypes() throws Exception {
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

        // Configure processor
        configureKineticaConnection(runner, testTableName);

        // Create Avro content with various types
        byte[] avroContent = generateAvroWithVariousTypes();

        runner.enqueue(avroContent);
        runner.run();

        // Verify
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 2);

        // Verify data types preserved
        GetRecordsResponse<Record> response = gpudb.getRecords(testTableName, 0, 10, null);
        Record record = response.getData().stream()
                .filter(r -> r.get("id").equals(1L))
                .findFirst()
                .orElseThrow();

        assertThat(record.get("int_val")).isEqualTo(42);
        assertThat(record.get("string_val")).isEqualTo("hello");
    }

    @Test
    @DisplayName("Should handle null values in Avro")
    void testNullValues() throws Exception {
        // Create table with nullable columns
        Type type = new Type(
                new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                new Type.Column("optional_value", Double.class, ColumnProperty.NULLABLE),
                new Type.Column("optional_name", String.class, ColumnProperty.NULLABLE)
        );
        createTestTable(testTableName, type);

        // Configure processor
        configureKineticaConnection(runner, testTableName);

        // Create Avro with null values
        byte[] avroContent = generateAvroWithNulls();

        runner.enqueue(avroContent);
        runner.run();

        // Verify
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 3);
    }

    @Test
    @DisplayName("Should handle large Avro file efficiently")
    void testLargeAvroFile() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor
        configureKineticaConnection(runner, testTableName);

        // Generate large Avro (10K records for faster test)
        int recordCount = 10000;
        byte[] avroContent = generateTestAvroData(recordCount);

        // Time the ingestion
        long startTime = System.currentTimeMillis();
        runner.enqueue(avroContent);
        runner.run();
        long duration = System.currentTimeMillis() - startTime;

        // Verify
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, recordCount);

        // Log performance
        double recordsPerSecond = recordCount / (duration / 1000.0);
        logger.info("Ingested {} Avro records in {}ms ({} records/sec)",
                recordCount, duration, String.format("%.2f", recordsPerSecond));
    }

    @Test
    @DisplayName("Should skip errors when configured")
    void testSkipErrors() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor with skip errors
        configureKineticaConnection(runner, testTableName);
        runner.setProperty("Skip Errors", "true");

        // Valid Avro content
        byte[] avroContent = generateTestAvroData(50);

        runner.enqueue(avroContent);
        runner.run();

        // Should succeed
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 50);
    }

    // ========== Helper Methods for Avro Generation ==========

    /**
     * Generates test Avro data with the simple schema (id, name, value, timestamp).
     */
    private byte[] generateTestAvroData(int recordCount) throws Exception {
        // Create Avro schema
        String schemaJson = "{" +
                "\"type\":\"record\"," +
                "\"name\":\"TestRecord\"," +
                "\"namespace\":\"com.kinetica.test\"," +
                "\"fields\":[" +
                "  {\"name\":\"id\",\"type\":\"long\"}," +
                "  {\"name\":\"name\",\"type\":\"string\"}," +
                "  {\"name\":\"value\",\"type\":\"double\"}," +
                "  {\"name\":\"timestamp\",\"type\":\"long\"}" +
                "]}";

        Schema schema = new Schema.Parser().parse(schemaJson);

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
        DataFileWriter<GenericRecord> dataFileWriter = new DataFileWriter<>(datumWriter);
        dataFileWriter.create(schema, outputStream);

        long baseTimestamp = System.currentTimeMillis();
        for (int i = 0; i < recordCount; i++) {
            GenericRecord record = new GenericData.Record(schema);
            record.put("id", (long) i);
            record.put("name", "name_" + i);
            record.put("value", i * 1.5);
            record.put("timestamp", baseTimestamp + i * 1000);
            dataFileWriter.append(record);
        }

        dataFileWriter.close();
        return outputStream.toByteArray();
    }

    /**
     * Generates Avro data with various types.
     */
    private byte[] generateAvroWithVariousTypes() throws Exception {
        String schemaJson = "{" +
                "\"type\":\"record\"," +
                "\"name\":\"VariousTypes\"," +
                "\"namespace\":\"com.kinetica.test\"," +
                "\"fields\":[" +
                "  {\"name\":\"id\",\"type\":\"long\"}," +
                "  {\"name\":\"int_val\",\"type\":\"int\"}," +
                "  {\"name\":\"long_val\",\"type\":\"long\"}," +
                "  {\"name\":\"float_val\",\"type\":\"float\"}," +
                "  {\"name\":\"double_val\",\"type\":\"double\"}," +
                "  {\"name\":\"string_val\",\"type\":\"string\"}" +
                "]}";

        Schema schema = new Schema.Parser().parse(schemaJson);

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
        DataFileWriter<GenericRecord> dataFileWriter = new DataFileWriter<>(datumWriter);
        dataFileWriter.create(schema, outputStream);

        // Record 1
        GenericRecord record1 = new GenericData.Record(schema);
        record1.put("id", 1L);
        record1.put("int_val", 42);
        record1.put("long_val", 9223372036854775807L);
        record1.put("float_val", 3.14f);
        record1.put("double_val", 2.718281828459045);
        record1.put("string_val", "hello");
        dataFileWriter.append(record1);

        // Record 2
        GenericRecord record2 = new GenericData.Record(schema);
        record2.put("id", 2L);
        record2.put("int_val", -100);
        record2.put("long_val", -1L);
        record2.put("float_val", -0.5f);
        record2.put("double_val", 0.0);
        record2.put("string_val", "world");
        dataFileWriter.append(record2);

        dataFileWriter.close();
        return outputStream.toByteArray();
    }

    /**
     * Generates Avro data with null values.
     */
    private byte[] generateAvroWithNulls() throws Exception {
        String schemaJson = "{" +
                "\"type\":\"record\"," +
                "\"name\":\"NullableRecord\"," +
                "\"namespace\":\"com.kinetica.test\"," +
                "\"fields\":[" +
                "  {\"name\":\"id\",\"type\":\"long\"}," +
                "  {\"name\":\"optional_value\",\"type\":[\"null\",\"double\"],\"default\":null}," +
                "  {\"name\":\"optional_name\",\"type\":[\"null\",\"string\"],\"default\":null}" +
                "]}";

        Schema schema = new Schema.Parser().parse(schemaJson);

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
        DataFileWriter<GenericRecord> dataFileWriter = new DataFileWriter<>(datumWriter);
        dataFileWriter.create(schema, outputStream);

        // Record with null optional_value
        GenericRecord record1 = new GenericData.Record(schema);
        record1.put("id", 1L);
        record1.put("optional_value", null);
        record1.put("optional_name", "has_name");
        dataFileWriter.append(record1);

        // Record with null optional_name
        GenericRecord record2 = new GenericData.Record(schema);
        record2.put("id", 2L);
        record2.put("optional_value", 100.5);
        record2.put("optional_name", null);
        dataFileWriter.append(record2);

        // Record with both nulls
        GenericRecord record3 = new GenericData.Record(schema);
        record3.put("id", 3L);
        record3.put("optional_value", null);
        record3.put("optional_name", null);
        dataFileWriter.append(record3);

        dataFileWriter.close();
        return outputStream.toByteArray();
    }
}
