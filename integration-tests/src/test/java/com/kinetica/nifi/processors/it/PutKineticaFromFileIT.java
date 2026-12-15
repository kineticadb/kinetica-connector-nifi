package com.kinetica.nifi.processors.it;

import com.gpudb.ColumnProperty;
import com.gpudb.GPUdbException;
import com.gpudb.Record;
import com.gpudb.Type;
import com.gpudb.protocol.GetRecordsResponse;
import com.kinetica.nifi.processors.PutKineticaFromFile;
import com.kinetica.nifi.processors.base.AbstractPutKineticaProcessor;

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for PutKineticaFromFile processor (CSV/TSV ingestion).
 *
 * <p>Tests require a running Kinetica instance.
 * Configure via: {@code -Dkinetica.url=http://host:9191}
 */
@DisplayName("PutKineticaFromFile Integration Tests")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PutKineticaFromFileIT extends AbstractKineticaIT {

    private TestRunner runner;
    private String testTableName;

    @BeforeEach
    void setUpRunner() throws GPUdbException {
        runner = TestRunners.newTestRunner(PutKineticaFromFile.class);
        testTableName = generateTestTableName();
    }

    @Test
    @DisplayName("Should ingest CSV file with header")
    void testCsvWithHeader() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor
        configureKineticaConnection(runner, testTableName);
        runner.setProperty("Delimiter", ",");
        runner.setProperty("File Has Header", "true");

        // Verify processor is valid
        runner.assertValid();

        // Create CSV content
        String csvContent = generateTestCsvData(100);

        // Enqueue and run
        runner.enqueue(csvContent);
        runner.run();

        // Verify success
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);

        // Verify records in Kinetica
        assertTableRecordCount(testTableName, 100);
    }

    @Test
    @DisplayName("Should ingest CSV file without header")
    void testCsvWithoutHeader() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor
        configureKineticaConnection(runner, testTableName);
        runner.setProperty("Delimiter", ",");
        runner.setProperty("File Has Header", "false");

        // Create CSV content without header
        StringBuilder sb = new StringBuilder();
        long baseTimestamp = System.currentTimeMillis();
        for (int i = 0; i < 50; i++) {
            sb.append(i).append(",");
            sb.append("name_").append(i).append(",");
            sb.append(i * 1.5).append(",");
            sb.append(baseTimestamp + i * 1000).append("\n");
        }

        runner.enqueue(sb.toString());
        runner.run();

        // Verify success
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 50);
    }

    @Test
    @DisplayName("Should handle quoted fields in CSV")
    void testCsvWithQuotedFields() throws Exception {
        // Create table with string columns
        Type type = new Type(
                new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                new Type.Column("description", String.class),
                new Type.Column("tags", String.class)
        );
        createTestTable(testTableName, type);

        // Configure processor
        configureKineticaConnection(runner, testTableName);
        runner.setProperty("Delimiter", ",");
        runner.setProperty("Quote Character", "\"");
        runner.setProperty("File Has Header", "true");

        // CSV with quoted fields containing commas
        String csvContent = "id,description,tags\n" +
                "1,\"Simple description\",\"tag1,tag2\"\n" +
                "2,\"Description with, comma\",\"tag3\"\n";

        runner.enqueue(csvContent);
        runner.run();

        // Verify success
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 2);

        // Verify quoted content was preserved
        GetRecordsResponse<Record> response = gpudb.getRecords(testTableName, 0, 10, null);
        List<Record> records = response.getData();

        // Find record with id=2
        Record record2 = records.stream()
                .filter(r -> r.get("id").equals(2L))
                .findFirst()
                .orElseThrow();
        assertThat(record2.get("description")).isEqualTo("Description with, comma");
    }

    @Test
    @DisplayName("Should ingest TSV file")
    void testTsvFile() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor for TSV
        configureKineticaConnection(runner, testTableName);
        runner.setProperty("Delimiter", "\\t");
        runner.setProperty("File Has Header", "true");

        // Create TSV content
        StringBuilder sb = new StringBuilder();
        sb.append("id\tname\tvalue\ttimestamp\n");
        long baseTimestamp = System.currentTimeMillis();
        for (int i = 0; i < 25; i++) {
            sb.append(i).append("\t");
            sb.append("name_").append(i).append("\t");
            sb.append(i * 2.5).append("\t");
            sb.append(baseTimestamp + i * 1000).append("\n");
        }

        runner.enqueue(sb.toString());
        runner.run();

        // Verify success
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, 25);
    }

    @Test
    @DisplayName("Should handle large CSV file efficiently")
    void testLargeCsvFile() throws Exception {
        // Create test table
        createSimpleTestTable(testTableName);

        // Configure processor
        configureKineticaConnection(runner, testTableName);
        runner.setProperty("Delimiter", ",");
        runner.setProperty("File Has Header", "true");

        // Generate large CSV (10K records for faster test)
        int recordCount = 10000;
        String csvContent = generateTestCsvData(recordCount);

        // Enqueue and run with timing
        long startTime = System.currentTimeMillis();
        runner.enqueue(csvContent);
        runner.run();
        long duration = System.currentTimeMillis() - startTime;

        // Verify success
        runner.assertAllFlowFilesTransferred(AbstractPutKineticaProcessor.REL_SUCCESS, 1);
        assertTableRecordCount(testTableName, recordCount);

        // Log performance
        double recordsPerSecond = recordCount / (duration / 1000.0);
        logger.info("Ingested {} CSV records in {}ms ({} records/sec)",
                recordCount, duration, String.format("%.2f", recordsPerSecond));
    }
}
