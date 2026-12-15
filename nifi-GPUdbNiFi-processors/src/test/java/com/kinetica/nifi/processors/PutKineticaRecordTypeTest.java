package com.kinetica.nifi.processors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;

import org.apache.nifi.serialization.SimpleRecordSchema;
import org.apache.nifi.serialization.record.RecordField;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.junit.Test;

import com.gpudb.ColumnProperty;
import com.gpudb.Type;

/**
 * Tests the table type PutKineticaRecord creates from a record schema.
 */
public class PutKineticaRecordTypeTest {

    private static Type typeFor(RecordField... fields) {
        return new PutKineticaRecord().createTypeFromSchema(new SimpleRecordSchema(Arrays.asList(fields)));
    }

    @Test
    public void nullableFieldMakesNullableColumn() {
        Type type = typeFor(
                new RecordField("id", RecordFieldType.INT.getDataType(), false),
                new RecordField("name", RecordFieldType.STRING.getDataType(), true));

        assertFalse(type.getColumn("id").isNullable());
        assertTrue(type.getColumn("name").isNullable());
    }

    @Test
    public void temporalFieldsGetTemporalColumnTypes() {
        Type type = typeFor(
                new RecordField("d", RecordFieldType.DATE.getDataType(), false),
                new RecordField("t", RecordFieldType.TIME.getDataType(), false),
                new RecordField("ts", RecordFieldType.TIMESTAMP.getDataType(), true));

        assertEquals(String.class, type.getColumn("d").getType());
        assertTrue(type.getColumn("d").getProperties().contains(ColumnProperty.DATE));
        assertEquals(String.class, type.getColumn("t").getType());
        assertTrue(type.getColumn("t").getProperties().contains(ColumnProperty.TIME));
        assertEquals(Long.class, type.getColumn("ts").getType());
        assertTrue(type.getColumn("ts").getProperties().contains(ColumnProperty.TIMESTAMP));
        assertTrue(type.getColumn("ts").isNullable());
    }
}
