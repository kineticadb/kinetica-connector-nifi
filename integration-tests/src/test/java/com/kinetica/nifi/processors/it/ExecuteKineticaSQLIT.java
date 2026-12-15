package com.kinetica.nifi.processors.it;

import com.gpudb.GPUdbException;
import com.kinetica.nifi.processors.ExecuteKineticaSQL;

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for ExecuteKineticaSQL processor.
 *
 * <p>Tests require a running Kinetica instance.
 * Configure via: {@code -Dkinetica.url=http://host:9191}
 */
@DisplayName("ExecuteKineticaSQL Integration Tests")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ExecuteKineticaSQLIT extends AbstractKineticaIT {

    private TestRunner runner;

    @BeforeEach
    void setUpRunner() {
        runner = TestRunners.newTestRunner(ExecuteKineticaSQL.class);
        configureBasicConnection(runner);
    }

    private void configureBasicConnection(TestRunner runner) {
        runner.setProperty(ExecuteKineticaSQL.PROP_SERVER, KINETICA_URL);
        if (KINETICA_USERNAME != null && !KINETICA_USERNAME.isEmpty()) {
            runner.setProperty(ExecuteKineticaSQL.PROP_USERNAME, KINETICA_USERNAME);
            runner.setProperty(ExecuteKineticaSQL.PROP_PASSWORD, KINETICA_PASSWORD);
        }
    }

    @Nested
    @DisplayName("DDL Statement Tests")
    class DdlTests {

        @Test
        @DisplayName("Should execute CREATE TABLE statement")
        void testCreateTable() throws Exception {
            String tableName = generateTestTableName();

            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "CREATE TABLE " + tableName + " (id BIGINT, name VARCHAR(100), value DOUBLE)");

            // Run
            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    ExecuteKineticaSQL.REL_SUCCESS).get(0);
            flowFile.assertAttributeEquals("kinetica.sql.status", "SUCCESS");

            // Verify table was created
            assertThat(tableExists(tableName)).isTrue();
        }

        @Test
        @DisplayName("Should execute DROP TABLE statement")
        void testDropTable() throws Exception {
            // First create a table
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);
            assertThat(tableExists(tableName)).isTrue();

            // Now drop it via SQL
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "DROP TABLE " + tableName);

            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);

            // Verify table was dropped
            assertThat(tableExists(tableName)).isFalse();
        }
    }

    @Nested
    @DisplayName("DML Statement Tests")
    class DmlTests {

        @Test
        @DisplayName("Should execute INSERT statement")
        void testInsertStatement() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "INSERT INTO " + tableName + " (id, name, value, timestamp) " +
                    "VALUES (1, 'test', 100.5, " + System.currentTimeMillis() + ")");

            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    ExecuteKineticaSQL.REL_SUCCESS).get(0);
            flowFile.assertAttributeEquals("kinetica.sql.status", "SUCCESS");

            // Check affected rows
            String affectedRows = flowFile.getAttribute("kinetica.sql.affected_rows");
            assertThat(Long.parseLong(affectedRows)).isGreaterThanOrEqualTo(1);

            // Verify record exists
            assertTableRecordCount(tableName, 1);
        }

        @Test
        @DisplayName("Should execute UPDATE statement")
        void testUpdateStatement() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            // Insert initial data
            gpudb.executeSql(
                    "INSERT INTO " + tableName + " (id, name, value, timestamp) VALUES (1, 'original', 100.0, " + System.currentTimeMillis() + ")",
                    0, -1, null, null, new HashMap<>());

            // Update via processor
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "UPDATE " + tableName + " SET name = 'updated' WHERE id = 1");

            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);
        }

        @Test
        @DisplayName("Should execute DELETE statement")
        void testDeleteStatement() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            // Insert data
            gpudb.executeSql(
                    "INSERT INTO " + tableName + " (id, name, value, timestamp) VALUES (1, 'to_delete', 100.0, " + System.currentTimeMillis() + ")",
                    0, -1, null, null, new HashMap<>());
            assertTableRecordCount(tableName, 1);

            // Delete via processor
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "DELETE FROM " + tableName + " WHERE id = 1");

            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);

            // Verify record deleted
            assertTableRecordCount(tableName, 0);
        }
    }

    @Nested
    @DisplayName("SQL Source Tests")
    class SqlSourceTests {

        @Test
        @DisplayName("Should read SQL from FlowFile content")
        void testSqlFromContent() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_CONTENT);

            // Enqueue FlowFile with SQL as content
            String sql = "INSERT INTO " + tableName + " (id, name, value, timestamp) VALUES (99, 'from_content', 99.9, " + System.currentTimeMillis() + ")";
            runner.enqueue(sql);

            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);
            assertTableRecordCount(tableName, 1);
        }

        @Test
        @DisplayName("Should read SQL from FlowFile attribute")
        void testSqlFromAttribute() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_ATTRIBUTE);

            // Enqueue FlowFile with SQL in attribute
            String sql = "INSERT INTO " + tableName + " (id, name, value, timestamp) VALUES (88, 'from_attr', 88.8, " + System.currentTimeMillis() + ")";
            Map<String, String> attrs = new HashMap<>();
            attrs.put("sql.statement", sql);
            runner.enqueue("", attrs);

            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);
            assertTableRecordCount(tableName, 1);
        }

        @Test
        @DisplayName("Should support expression language in SQL")
        void testExpressionLanguage() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "INSERT INTO ${target.table} (id, name, value, timestamp) VALUES (${record.id}, '${record.name}', ${record.value}, " + System.currentTimeMillis() + ")");

            // Enqueue FlowFile with attributes
            Map<String, String> attrs = new HashMap<>();
            attrs.put("target.table", tableName);
            attrs.put("record.id", "77");
            attrs.put("record.name", "expression_test");
            attrs.put("record.value", "77.7");
            runner.enqueue("", attrs);

            runner.run();

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);
            assertTableRecordCount(tableName, 1);
        }
    }

    @Nested
    @DisplayName("Error Handling Tests")
    class ErrorHandlingTests {

        @Test
        @DisplayName("Should route to failure on SQL error when failOnError=true")
        void testFailOnError() throws Exception {
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "INSERT INTO nonexistent_table_" + System.currentTimeMillis() + " VALUES (1)");
            runner.setProperty(ExecuteKineticaSQL.PROP_FAIL_ON_ERROR, "true");

            runner.run();

            // Should go to failure
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_FAILURE, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    ExecuteKineticaSQL.REL_FAILURE).get(0);
            flowFile.assertAttributeEquals("kinetica.sql.status", "ERROR");
            flowFile.assertAttributeExists("kinetica.sql.error");
        }

        @Test
        @DisplayName("Should route to success with error attributes when failOnError=false")
        void testContinueOnError() throws Exception {
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT,
                    "INSERT INTO nonexistent_table_" + System.currentTimeMillis() + " VALUES (1)");
            runner.setProperty(ExecuteKineticaSQL.PROP_FAIL_ON_ERROR, "false");

            runner.run();

            // Should go to success with error info
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);

            MockFlowFile flowFile = runner.getFlowFilesForRelationship(
                    ExecuteKineticaSQL.REL_SUCCESS).get(0);
            flowFile.assertAttributeEquals("kinetica.sql.status", "ERROR");
            flowFile.assertAttributeExists("kinetica.sql.error");
        }
    }

    @Nested
    @DisplayName("Performance Tests")
    class PerformanceTests {

        @Test
        @DisplayName("Should handle batch INSERT efficiently")
        void testBatchInsert() throws Exception {
            String tableName = generateTestTableName();
            createSimpleTestTable(tableName);

            // Build batch insert
            StringBuilder sql = new StringBuilder();
            sql.append("INSERT INTO ").append(tableName).append(" (id, name, value, timestamp) VALUES ");
            long ts = System.currentTimeMillis();
            for (int i = 0; i < 1000; i++) {
                if (i > 0) sql.append(",");
                sql.append("(").append(i).append(",'name_").append(i).append("',")
                   .append(i * 1.5).append(",").append(ts + i).append(")");
            }

            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_SOURCE, ExecuteKineticaSQL.SQL_SOURCE_PROPERTY);
            runner.setProperty(ExecuteKineticaSQL.PROP_SQL_STATEMENT, sql.toString());

            long startTime = System.currentTimeMillis();
            runner.run();
            long duration = System.currentTimeMillis() - startTime;

            // Verify success
            runner.assertAllFlowFilesTransferred(ExecuteKineticaSQL.REL_SUCCESS, 1);
            assertTableRecordCount(tableName, 1000);

            logger.info("Batch INSERT of 1000 records completed in {}ms", duration);
        }
    }
}
