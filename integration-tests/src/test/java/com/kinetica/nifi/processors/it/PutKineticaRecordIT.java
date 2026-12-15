package com.kinetica.nifi.processors.it;

import com.gpudb.ColumnProperty;
import com.gpudb.GPUdbException;
import com.gpudb.Record;
import com.gpudb.Type;
import com.gpudb.protocol.GetRecordsResponse;
import com.kinetica.nifi.processors.PutKineticaRecord;
import com.kinetica.nifi.processors.base.AbstractPutKineticaProcessor;

import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for PutKineticaRecord processor.
 *
 * <p>Tests require a running Kinetica instance.
 * Configure via: {@code -Dkinetica.url=http://host:9191}
 *
 * <p>Note: Full Record API tests require controller services (JsonTreeReader, CSVReader, etc.)
 * which are complex to set up in integration tests. These tests focus on property validation
 * and basic processor configuration. For full Record API testing, use unit tests with mocked
 * controller services.
 */
@DisplayName("PutKineticaRecord Integration Tests")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class PutKineticaRecordIT extends AbstractKineticaIT {

    private TestRunner runner;
    private String testTableName;

    @BeforeEach
    void setUpRunner() throws GPUdbException {
        runner = TestRunners.newTestRunner(PutKineticaRecord.class);
        testTableName = generateTestTableName();
    }

    @Nested
    @DisplayName("Property Validation Tests")
    class PropertyValidationTests {

        @Test
        @DisplayName("Should require Server URL and Table Name")
        void testRequiredProperties() {
            // Missing required properties
            runner.assertNotValid();

            // Add Server URL
            runner.setProperty("Server URL", KINETICA_URL);
            runner.assertNotValid();

            // Add Table Name - still needs Record Reader
            runner.setProperty("Table Name", testTableName);
            runner.assertNotValid(); // Record Reader is required
        }

        @Test
        @DisplayName("Should support batch size configuration")
        void testBatchSizeProperty() {
            runner.setProperty("Server URL", KINETICA_URL);
            runner.setProperty("Table Name", testTableName);

            // Default batch size
            runner.setProperty(AbstractPutKineticaProcessor.PROP_BATCH_SIZE, "500");
            runner.assertNotValid(); // Still needs Record Reader

            // Large batch size
            runner.setProperty(AbstractPutKineticaProcessor.PROP_BATCH_SIZE, "10000");
            runner.assertNotValid(); // Still needs Record Reader
        }

        @Test
        @DisplayName("Should support update on existing PK")
        void testUpdateOnExistingPkProperty() {
            runner.setProperty("Server URL", KINETICA_URL);
            runner.setProperty("Table Name", testTableName);

            // Enable update on existing PK
            runner.setProperty(AbstractPutKineticaProcessor.PROP_UPDATE_ON_EXISTING_PK, "true");
            runner.assertNotValid(); // Still needs Record Reader

            // Disable (default)
            runner.setProperty(AbstractPutKineticaProcessor.PROP_UPDATE_ON_EXISTING_PK, "false");
            runner.assertNotValid();
        }

        @Test
        @DisplayName("Should support connection options")
        void testConnectionOptions() {
            runner.setProperty("Server URL", KINETICA_URL);
            runner.setProperty("Table Name", testTableName);

            // Disable auto discovery (for load balancer scenarios)
            runner.setProperty(PutKineticaRecord.PROP_DISABLE_AUTO_DISCOVERY, "true");
            runner.assertNotValid(); // Still needs Record Reader

            // Disable failover
            runner.setProperty(PutKineticaRecord.PROP_DISABLE_FAILOVER, "true");
            runner.assertNotValid();
        }

        @Test
        @DisplayName("Should support SSL configuration")
        void testSslConfiguration() {
            runner.setProperty("Server URL", "https://localhost:9191");
            runner.setProperty("Table Name", testTableName);

            runner.setProperty(PutKineticaRecord.PROP_USE_SSL, "true");
            runner.setProperty(PutKineticaRecord.PROP_SSL_BYPASS_CERT_CHECK, "true");
            runner.assertNotValid(); // Still needs Record Reader
        }

    }

    @Nested
    @DisplayName("Processor Configuration Tests")
    class ProcessorConfigurationTests {

        @Test
        @DisplayName("Should have correct relationships")
        void testRelationships() {
            PutKineticaRecord processor = (PutKineticaRecord) runner.getProcessor();

            assertThat(processor.getRelationships())
                    .contains(AbstractPutKineticaProcessor.REL_SUCCESS)
                    .contains(AbstractPutKineticaProcessor.REL_FAILURE)
                    .hasSize(2);
        }

        @Test
        @DisplayName("Should have Record Reader property")
        void testRecordReaderProperty() {
            PutKineticaRecord processor = (PutKineticaRecord) runner.getProcessor();

            assertThat(processor.getSupportedPropertyDescriptors())
                    .anyMatch(pd -> pd.getName().equals("record-reader"));
        }

        @Test
        @DisplayName("Should have key Put processor properties")
        void testPutProcessorProperties() {
            PutKineticaRecord processor = (PutKineticaRecord) runner.getProcessor();

            // PutKineticaRecord has a subset of Put properties since it uses Record API
            // It doesn't have PROP_SCHEMA, PROP_AVRO_SCHEMA (uses Record Reader's schema)
            assertThat(processor.getSupportedPropertyDescriptors())
                    .contains(AbstractPutKineticaProcessor.PROP_BATCH_SIZE)
                    .contains(AbstractPutKineticaProcessor.PROP_UPDATE_ON_EXISTING_PK);
        }
    }

    @Nested
    @DisplayName("Table Preparation Tests")
    class TablePreparationTests {

        @Test
        @DisplayName("Should create test table for Record API ingestion")
        void testTableCreation() throws Exception {
            // This test verifies that we can create a table that would be suitable
            // for Record API ingestion

            Type type = new Type(
                    new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                    new Type.Column("name", String.class),
                    new Type.Column("value", Double.class),
                    new Type.Column("timestamp", Long.class, ColumnProperty.TIMESTAMP)
            );

            createTestTable(testTableName, type);

            // Verify table exists
            assertThat(tableExists(testTableName)).isTrue();

            // Verify initial count is 0
            assertTableRecordCount(testTableName, 0);
        }

        @Test
        @DisplayName("Should create table with nullable columns")
        void testNullableColumns() throws Exception {
            Type type = new Type(
                    new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                    new Type.Column("optional_value", Double.class, ColumnProperty.NULLABLE),
                    new Type.Column("optional_name", String.class, ColumnProperty.NULLABLE)
            );

            createTestTable(testTableName, type);
            assertThat(tableExists(testTableName)).isTrue();
        }

        @Test
        @DisplayName("Should create table with various data types")
        void testVariousDataTypes() throws Exception {
            Type type = new Type(
                    new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                    new Type.Column("int_val", Integer.class),
                    new Type.Column("long_val", Long.class),
                    new Type.Column("float_val", Float.class),
                    new Type.Column("double_val", Double.class),
                    new Type.Column("string_val", String.class)
            );

            createTestTable(testTableName, type);
            assertThat(tableExists(testTableName)).isTrue();
        }
    }
}
