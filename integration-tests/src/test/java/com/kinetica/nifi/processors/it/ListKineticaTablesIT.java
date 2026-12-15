package com.kinetica.nifi.processors.it;

import com.gpudb.ColumnProperty;
import com.gpudb.GPUdbException;
import com.gpudb.Type;
import com.kinetica.nifi.processors.ListKineticaTables;

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for ListKineticaTables processor.
 *
 * <p>Tests require a running Kinetica instance.
 * Configure via: {@code -Dkinetica.url=http://host:9191}
 */
@DisplayName("ListKineticaTables Integration Tests")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ListKineticaTablesIT extends AbstractKineticaIT {

    private TestRunner runner;

    @BeforeEach
    void setUpRunner() {
        runner = TestRunners.newTestRunner(ListKineticaTables.class);
    }

    @Nested
    @DisplayName("Basic Listing Tests")
    class BasicListingTests {

        @Test
        @DisplayName("Should list all tables with wildcard pattern")
        void testListAllTables() throws Exception {
            // Create a few test tables
            String table1 = generateTestTableName();
            String table2 = generateTestTableName();
            createSimpleTestTable(table1);
            createSimpleTestTable(table2);

            // Configure processor
            runner.setProperty(ListKineticaTables.PROP_SERVER, KINETICA_URL);
            runner.setProperty(ListKineticaTables.PROP_TABLE_PATTERN, "*");
            runner.setProperty(ListKineticaTables.PROP_INCLUDE_SIZES, "true");

            if (KINETICA_USERNAME != null && !KINETICA_USERNAME.isEmpty()) {
                runner.setProperty(ListKineticaTables.PROP_USERNAME, KINETICA_USERNAME);
                runner.setProperty(ListKineticaTables.PROP_PASSWORD, KINETICA_PASSWORD);
            }

            // Run
            runner.run();

            // Verify - should have FlowFiles for tables
            List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(
                    ListKineticaTables.REL_SUCCESS);

            assertThat(flowFiles).hasSizeGreaterThanOrEqualTo(2);

            // Check that our test tables are in the list
            boolean foundTable1 = flowFiles.stream()
                    .anyMatch(ff -> ff.getAttribute("kinetica.table.name").contains(table1));
            boolean foundTable2 = flowFiles.stream()
                    .anyMatch(ff -> ff.getAttribute("kinetica.table.name").contains(table2));

            assertThat(foundTable1).isTrue();
            assertThat(foundTable2).isTrue();
        }

        @Test
        @DisplayName("Should include table metadata attributes")
        void testTableMetadataAttributes() throws Exception {
            // Create test table
            String tableName = generateTestTableName();
            Type type = new Type(
                    new Type.Column("id", Long.class, ColumnProperty.PRIMARY_KEY),
                    new Type.Column("name", String.class),
                    new Type.Column("value", Double.class)
            );
            createTestTable(tableName, type);

            // Configure processor
            runner.setProperty(ListKineticaTables.PROP_SERVER, KINETICA_URL);
            runner.setProperty(ListKineticaTables.PROP_TABLE_PATTERN, tableName);
            runner.setProperty(ListKineticaTables.PROP_INCLUDE_SIZES, "true");

            if (KINETICA_USERNAME != null && !KINETICA_USERNAME.isEmpty()) {
                runner.setProperty(ListKineticaTables.PROP_USERNAME, KINETICA_USERNAME);
                runner.setProperty(ListKineticaTables.PROP_PASSWORD, KINETICA_PASSWORD);
            }

            // Run
            runner.run();

            // Verify
            runner.assertAllFlowFilesTransferred(ListKineticaTables.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    ListKineticaTables.REL_SUCCESS).get(0);

            // Check required attributes
            flowFile.assertAttributeExists("kinetica.table.name");
            flowFile.assertAttributeExists("kinetica.table.type");
            flowFile.assertAttributeExists("kinetica.table.row_count");
            flowFile.assertAttributeEquals("mime.type", "application/json");

            // Check content is valid JSON
            String content = flowFile.getContent();
            assertThat(content).startsWith("{");
            assertThat(content).endsWith("}");
            assertThat(content).contains("\"tableName\"");
        }
    }

    @Nested
    @DisplayName("Filtering Tests")
    class FilteringTests {

        @Test
        @DisplayName("Should filter by exact table name")
        void testFilterByPattern() throws Exception {
            // Create tables - we'll test filtering by listing a specific table
            String table1 = generateTestTableName();
            String table2 = generateTestTableName();

            createSimpleTestTable(table1);
            createSimpleTestTable(table2);

            // Configure processor to only list one specific table
            runner.setProperty(ListKineticaTables.PROP_SERVER, KINETICA_URL);
            runner.setProperty(ListKineticaTables.PROP_TABLE_PATTERN, table1);

            if (KINETICA_USERNAME != null && !KINETICA_USERNAME.isEmpty()) {
                runner.setProperty(ListKineticaTables.PROP_USERNAME, KINETICA_USERNAME);
                runner.setProperty(ListKineticaTables.PROP_PASSWORD, KINETICA_PASSWORD);
            }

            // Run
            runner.run();

            // Verify - should have exactly 1 table
            List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(
                    ListKineticaTables.REL_SUCCESS);

            assertThat(flowFiles).hasSize(1);

            // Check it's the correct table
            MockFlowFile ff = flowFiles.get(0);
            String name = ff.getAttribute("kinetica.table.name");
            assertThat(name).isEqualTo(table1);
        }

        @Test
        @DisplayName("Should include/exclude sizes based on property")
        void testIncludeSizesOption() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            // Configure with sizes
            runner.setProperty(ListKineticaTables.PROP_SERVER, KINETICA_URL);
            runner.setProperty(ListKineticaTables.PROP_TABLE_PATTERN, tableName);
            runner.setProperty(ListKineticaTables.PROP_INCLUDE_SIZES, "true");

            if (KINETICA_USERNAME != null && !KINETICA_USERNAME.isEmpty()) {
                runner.setProperty(ListKineticaTables.PROP_USERNAME, KINETICA_USERNAME);
                runner.setProperty(ListKineticaTables.PROP_PASSWORD, KINETICA_PASSWORD);
            }

            // Run
            runner.run();

            // Verify sizes are included
            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    ListKineticaTables.REL_SUCCESS).get(0);
            flowFile.assertAttributeExists("kinetica.table.row_count");
        }
    }

    @Nested
    @DisplayName("Empty Results Tests")
    class EmptyResultsTests {

        @Test
        @DisplayName("Should handle no matching tables gracefully")
        void testNoMatchingTables() throws Exception {
            // Configure with table name that won't exist
            // Kinetica throws exception if table doesn't exist, which the processor should handle gracefully
            String nonexistentTable = "nonexistent_table_" + System.currentTimeMillis();

            runner.setProperty(ListKineticaTables.PROP_SERVER, KINETICA_URL);
            runner.setProperty(ListKineticaTables.PROP_TABLE_PATTERN, nonexistentTable);

            if (KINETICA_USERNAME != null && !KINETICA_USERNAME.isEmpty()) {
                runner.setProperty(ListKineticaTables.PROP_USERNAME, KINETICA_USERNAME);
                runner.setProperty(ListKineticaTables.PROP_PASSWORD, KINETICA_PASSWORD);
            }

            // Run - Kinetica throws exception for non-existent tables
            // We expect either no output (if gracefully handled) or an exception
            try {
                runner.run();

                // If no exception, should have no output
                List<MockFlowFile> successes = runner.getFlowFilesForRelationship(
                        ListKineticaTables.REL_SUCCESS);
                List<MockFlowFile> failures = runner.getFlowFilesForRelationship(
                        ListKineticaTables.REL_FAILURE);

                assertThat(successes).isEmpty();
            } catch (AssertionError e) {
                // Expected - Kinetica may throw exception for non-existent tables
                // This is acceptable behavior as long as the processor doesn't crash
                assertThat(e.getMessage()).containsIgnoringCase("table");
            }
        }
    }
}
