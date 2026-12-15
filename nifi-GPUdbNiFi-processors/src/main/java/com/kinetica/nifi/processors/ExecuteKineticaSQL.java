package com.kinetica.nifi.processors;

import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;

import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.ReadsAttribute;
import org.apache.nifi.annotation.behavior.ReadsAttributes;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.migration.PropertyConfiguration;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import com.gpudb.GPUdbException;
import com.gpudb.Record;
import com.gpudb.protocol.ExecuteSqlResponse;
import com.kinetica.nifi.processors.base.AbstractKineticaProcessor;

/**
 * NiFi processor that executes arbitrary SQL statements against Kinetica.
 *
 * <p>This processor can execute any SQL statement supported by Kinetica including:
 * <ul>
 *   <li>DDL: CREATE TABLE, DROP TABLE, ALTER TABLE, CREATE INDEX</li>
 *   <li>DML: INSERT, UPDATE, DELETE, UPSERT</li>
 *   <li>DCL: GRANT, REVOKE</li>
 *   <li>Utility: TRUNCATE, VACUUM, ANALYZE</li>
 * </ul>
 *
 * <p>For SELECT queries, consider using QueryKineticaToCSV or QueryKineticaToJSON
 * processors which are optimized for result handling.
 *
 * <p>The SQL can be provided either as a property value or from the FlowFile content.
 *
 * @author Kinetica Engineering
 * @version 7.2.0.0
 * @since 7.2.0.0
 */
@Tags({"Kinetica", "SQL", "execute", "DDL", "DML", "database", "update", "insert", "delete", "create"})
@CapabilityDescription("Executes arbitrary SQL statements against a Kinetica database. " +
        "Supports DDL (CREATE, DROP, ALTER), DML (INSERT, UPDATE, DELETE), and utility statements. " +
        "The SQL can be provided as a property or read from the FlowFile content. " +
        "Emits FlowFiles with execution status and affected row counts.")
@ReadsAttributes({
        @ReadsAttribute(attribute = "sql.statement", description = "SQL statement to execute (when using 'From Attribute' mode)")
})
@WritesAttributes({
        @WritesAttribute(attribute = "kinetica.sql.statement", description = "The SQL statement that was executed"),
        @WritesAttribute(attribute = "kinetica.sql.affected_rows", description = "Number of rows affected by the statement"),
        @WritesAttribute(attribute = "kinetica.sql.execution_time_ms", description = "Time taken to execute the statement in milliseconds"),
        @WritesAttribute(attribute = "kinetica.sql.status", description = "Execution status: SUCCESS or ERROR"),
        @WritesAttribute(attribute = "kinetica.sql.error", description = "Error message if execution failed"),
        @WritesAttribute(attribute = "kinetica.sql.result_count", description = "Number of rows written to the content, with 'Return Results as JSON'")
})
@InputRequirement(InputRequirement.Requirement.INPUT_ALLOWED)
public class ExecuteKineticaSQL extends AbstractKineticaProcessor {

    private static final String PROCESSOR_NAME = "ExecuteKineticaSQL";

    static final String OBSOLETE_EXECUTION_TIMEOUT = "Execution Timeout";

    private static final ObjectWriter RESULTS_WRITER = new ObjectMapper().writerWithDefaultPrettyPrinter();

    // ========== SQL SOURCE OPTIONS ==========
    public static final String SQL_SOURCE_PROPERTY = "Property Value";
    public static final String SQL_SOURCE_CONTENT = "FlowFile Content";
    public static final String SQL_SOURCE_ATTRIBUTE = "FlowFile Attribute";

    // ========== PROPERTY DESCRIPTORS ==========

    public static final PropertyDescriptor PROP_SQL_SOURCE = new PropertyDescriptor.Builder()
            .name("SQL Source")
            .displayName("SQL Source")
            .description("Specifies where the SQL statement comes from: " +
                    "'Property Value' uses the SQL Statement property, " +
                    "'FlowFile Content' reads SQL from the FlowFile body, " +
                    "'FlowFile Attribute' reads from the 'sql.statement' attribute.")
            .required(true)
            .defaultValue(SQL_SOURCE_PROPERTY)
            .allowableValues(SQL_SOURCE_PROPERTY, SQL_SOURCE_CONTENT, SQL_SOURCE_ATTRIBUTE)
            .build();

    public static final PropertyDescriptor PROP_SQL_STATEMENT = new PropertyDescriptor.Builder()
            .name("SQL Statement")
            .displayName("SQL Statement")
            .description("The SQL statement to execute. Supports Expression Language. " +
                    "Used when 'SQL Source' is set to 'Property Value'.")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor PROP_FAIL_ON_ERROR = new PropertyDescriptor.Builder()
            .name("Fail on Error")
            .displayName("Fail on Error")
            .description("If true, route FlowFile to failure on SQL execution error. " +
                    "If false, route to success with error details in attributes.")
            .required(false)
            .defaultValue("true")
            .allowableValues("true", "false")
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .build();

    public static final PropertyDescriptor PROP_RETURN_RESULTS = new PropertyDescriptor.Builder()
            .name("Return Results")
            .displayName("Return Results as JSON")
            .description("If true and the SQL returns rows (e.g., SELECT, SHOW), " +
                    "replace the FlowFile content with JSON holding the rows and the response's counts. " +
                    "Rows beyond what the server returns in one response are left out, and " +
                    "'hasMoreRecords' is true. For large result sets, use the Query processors instead.")
            .required(false)
            .defaultValue("false")
            .allowableValues("true", "false")
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .build();

    // ========== RELATIONSHIPS ==========

    public static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("Successfully executed SQL statements")
            .build();

    public static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("FlowFiles with SQL statements that failed to execute")
            .build();

    // ========== STATE ==========

    private volatile String sqlSource;
    private volatile boolean failOnError;
    private volatile boolean returnResults;

    private List<PropertyDescriptor> descriptors;
    private Set<Relationship> relationships;

    @Override
    protected void init(org.apache.nifi.processor.ProcessorInitializationContext context) {
        List<PropertyDescriptor> props = new ArrayList<>();
        // Add base descriptors but remove TABLE since we're using raw SQL
        props.add(PROP_SERVER);
        props.add(PROP_USERNAME);
        props.add(PROP_PASSWORD);
        props.add(PROP_USE_SSL);
        props.add(PROP_SSL_BYPASS_CERT_CHECK);
        props.add(PROP_CONNECTION_TIMEOUT);
        props.add(PROP_SOCKET_TIMEOUT);
        props.add(PROP_CONNECTION_POOL_SIZE);
        props.add(PROP_DISABLE_AUTO_DISCOVERY);
        props.add(PROP_DISABLE_FAILOVER);
        // Processor-specific properties
        props.add(PROP_SQL_SOURCE);
        props.add(PROP_SQL_STATEMENT);
        props.add(PROP_FAIL_ON_ERROR);
        props.add(PROP_RETURN_RESULTS);
        this.descriptors = Collections.unmodifiableList(props);

        Set<Relationship> rels = new HashSet<>();
        rels.add(REL_SUCCESS);
        rels.add(REL_FAILURE);
        this.relationships = Collections.unmodifiableSet(rels);
    }

    /**
     * Removes the "Execution Timeout" property, which flows saved by earlier
     * versions carry with a value; the wait for a statement's response is
     * Socket Timeout.
     */
    @Override
    public void migrateProperties(final PropertyConfiguration config) {
        config.removeProperty(OBSOLETE_EXECUTION_TIMEOUT);
    }

    @Override
    public Set<Relationship> getRelationships() {
        return relationships;
    }

    @Override
    public List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return descriptors;
    }

    @Override
    @OnScheduled
    public void onScheduled(final ProcessContext context) throws ProcessException {
        // Initialize connection (skip table validation for SQL execution)
        try {
            // Cache SSL/connection configuration
            useSSL = context.getProperty(PROP_USE_SSL).asBoolean();
            bypassCertCheck = context.getProperty(PROP_SSL_BYPASS_CERT_CHECK).asBoolean();
            connectionTimeout = (int) context.getProperty(PROP_CONNECTION_TIMEOUT)
                    .asTimePeriod(java.util.concurrent.TimeUnit.MILLISECONDS).longValue();
            socketTimeout = (int) context.getProperty(PROP_SOCKET_TIMEOUT)
                    .asTimePeriod(java.util.concurrent.TimeUnit.MILLISECONDS).longValue();
            connectionPoolSize = context.getProperty(PROP_CONNECTION_POOL_SIZE).asInteger();
            disableAutoDiscovery = context.getProperty(PROP_DISABLE_AUTO_DISCOVERY).asBoolean();
            disableFailover = context.getProperty(PROP_DISABLE_FAILOVER).asBoolean();

            // Create GPUdb connection
            gpudb = createGPUdbConnection(context);

            getLogger().info("Connected to Kinetica server for SQL execution: {}",
                    gpudb.getURL());
        } catch (com.gpudb.GPUdbException e) {
            throw new ProcessException("Failed to connect to Kinetica: " + e.getMessage(), e);
        }

        // Cache processor-specific settings
        sqlSource = context.getProperty(PROP_SQL_SOURCE).getValue();
        failOnError = context.getProperty(PROP_FAIL_ON_ERROR).asBoolean();
        returnResults = context.getProperty(PROP_RETURN_RESULTS).asBoolean();
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();

        // For property-based SQL without input, we still need to execute
        if (flowFile == null) {
            if (SQL_SOURCE_PROPERTY.equals(sqlSource)) {
                flowFile = session.create();
            } else {
                return; // Need input FlowFile for content or attribute source
            }
        }

        final long startTime = System.currentTimeMillis();
        String sqlStatement = null;

        try {
            // Get SQL statement based on source
            sqlStatement = getSqlStatement(context, session, flowFile);

            if (sqlStatement == null || sqlStatement.trim().isEmpty()) {
                getLogger().error("No SQL statement provided");
                flowFile = session.putAttribute(flowFile, "kinetica.sql.status", "ERROR");
                flowFile = session.putAttribute(flowFile, "kinetica.sql.error", "No SQL statement provided");
                session.transfer(flowFile, REL_FAILURE);
                return;
            }

            // Log the SQL (truncated for long statements)
            String logSql = sqlStatement.length() > 200
                    ? sqlStatement.substring(0, 200) + "..."
                    : sqlStatement;
            getLogger().debug("{}: Executing SQL: {}", PROCESSOR_NAME, logSql);

            // Build execution options
            Map<String, String> options = new HashMap<>();

            // Execute SQL
            ExecuteSqlResponse response = gpudb.executeSql(
                    sqlStatement,
                    0,  // offset
                    -1, // limit (-1 = all, but typically DML doesn't return rows)
                    null, // request_schema_str
                    null, // data
                    options
            );

            long executionTime = System.currentTimeMillis() - startTime;

            // Set success attributes
            flowFile = session.putAttribute(flowFile, "kinetica.sql.statement", truncateForAttribute(sqlStatement));
            flowFile = session.putAttribute(flowFile, "kinetica.sql.affected_rows",
                    String.valueOf(response.getCountAffected()));
            flowFile = session.putAttribute(flowFile, "kinetica.sql.execution_time_ms",
                    String.valueOf(executionTime));
            flowFile = session.putAttribute(flowFile, "kinetica.sql.status", "SUCCESS");

            // If returning results, write to FlowFile content
            if (returnResults && response.getTotalNumberOfRecords() > 0) {
                final String jsonResults = buildResultsJson(response);
                flowFile = session.write(flowFile, (OutputStream out) ->
                        out.write(jsonResults.getBytes(StandardCharsets.UTF_8)));
                flowFile = session.putAttribute(flowFile, "mime.type", "application/json");
                flowFile = session.putAttribute(flowFile, "kinetica.sql.result_count",
                        String.valueOf(response.getData() != null ? response.getData().size() : 0));
            }

            session.transfer(flowFile, REL_SUCCESS);

            getLogger().info("{}: Executed SQL successfully. Affected rows: {}, Time: {}ms",
                    PROCESSOR_NAME, response.getCountAffected(), executionTime);

        } catch (GPUdbException e) {
            long executionTime = System.currentTimeMillis() - startTime;
            String errorMessage = e.getMessage();

            getLogger().error("{}: SQL execution failed: {}", PROCESSOR_NAME, errorMessage, e);

            flowFile = session.putAttribute(flowFile, "kinetica.sql.statement",
                    truncateForAttribute(sqlStatement != null ? sqlStatement : ""));
            flowFile = session.putAttribute(flowFile, "kinetica.sql.execution_time_ms",
                    String.valueOf(executionTime));
            flowFile = session.putAttribute(flowFile, "kinetica.sql.status", "ERROR");
            flowFile = session.putAttribute(flowFile, "kinetica.sql.error", errorMessage);

            if (failOnError) {
                session.transfer(flowFile, REL_FAILURE);
            } else {
                session.transfer(flowFile, REL_SUCCESS);
            }
        } catch (Exception e) {
            getLogger().error("{}: Unexpected error: {}", PROCESSOR_NAME, e.getMessage(), e);
            flowFile = session.putAttribute(flowFile, "kinetica.sql.status", "ERROR");
            flowFile = session.putAttribute(flowFile, "kinetica.sql.error", e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
        }
    }

    /**
     * Gets the SQL statement based on the configured source.
     */
    private String getSqlStatement(ProcessContext context, ProcessSession session, FlowFile flowFile) {
        switch (sqlSource) {
            case SQL_SOURCE_PROPERTY:
                return context.getProperty(PROP_SQL_STATEMENT)
                        .evaluateAttributeExpressions(flowFile)
                        .getValue();

            case SQL_SOURCE_CONTENT:
                StringBuilder contentBuilder = new StringBuilder();
                session.read(flowFile, in -> {
                    byte[] buffer = new byte[8192];
                    int bytesRead;
                    while ((bytesRead = in.read(buffer)) != -1) {
                        contentBuilder.append(new String(buffer, 0, bytesRead, StandardCharsets.UTF_8));
                    }
                });
                return contentBuilder.toString().trim();

            case SQL_SOURCE_ATTRIBUTE:
                return flowFile.getAttribute("sql.statement");

            default:
                return null;
        }
    }

    /**
     * Builds the JSON written as FlowFile content: the response's counts, the
     * rows it returned, and its info map. {@code hasMoreRecords} is true when
     * the server returned fewer rows than the statement produced.
     */
    static String buildResultsJson(ExecuteSqlResponse response) throws JsonProcessingException {
        List<Map<String, Object>> rows = new ArrayList<>();
        if (response.getData() != null) {
            for (Record record : response.getData()) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (Map.Entry<String, Object> column : record.getDataMap().entrySet()) {
                    row.put(column.getKey(), toJsonValue(column.getValue()));
                }
                rows.add(row);
            }
        }

        Map<String, Object> json = new LinkedHashMap<>();
        json.put("countAffected", response.getCountAffected());
        json.put("totalRecords", response.getTotalNumberOfRecords());
        json.put("hasMoreRecords", response.getHasMoreRecords());
        json.put("records", rows);
        json.put("info", response.getInfo() != null ? response.getInfo() : Collections.emptyMap());
        return RESULTS_WRITER.writeValueAsString(json);
    }

    /**
     * Converts a column value to one JSON can hold: binary columns become
     * Base64 strings; everything else is a string, a number or null.
     */
    private static Object toJsonValue(Object value) {
        if (value instanceof ByteBuffer) {
            ByteBuffer buffer = ((ByteBuffer) value).duplicate();
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return Base64.getEncoder().encodeToString(bytes);
        }
        return value;
    }

    /**
     * Truncates a string for safe storage in FlowFile attributes.
     */
    private String truncateForAttribute(String value) {
        if (value == null) return "";
        final int MAX_ATTR_LENGTH = 1000;
        if (value.length() <= MAX_ATTR_LENGTH) {
            return value;
        }
        return value.substring(0, MAX_ATTR_LENGTH) + "...[truncated]";
    }
}
