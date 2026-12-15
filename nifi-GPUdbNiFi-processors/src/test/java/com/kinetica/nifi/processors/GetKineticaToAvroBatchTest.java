package com.kinetica.nifi.processors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;

/**
 * Tests how many queued records one run of a Get processor takes: whatever has
 * arrived, up to the batch size, oldest first.
 */
public class GetKineticaToAvroBatchTest {

    private static final Schema SCHEMA = SchemaBuilder.record("t").fields().requiredInt("id").endRecord();

    /** Exposes the record queue, which the table monitor fills in a real run. */
    private static class QueuedProcessor extends GetKineticaToAvro {
        QueuedProcessor(int records) {
            recordQueue = new ConcurrentLinkedQueue<>();
            for (int i = 0; i < records; i++) {
                GenericRecord record = new GenericData.Record(SCHEMA);
                record.put("id", i);
                recordQueue.add(record);
            }
        }

        List<GenericRecord> poll(int max) {
            return pollRecordQueue(max);
        }

        int queued() {
            return recordQueue.size();
        }
    }

    @Test
    public void partialBatchIsTakenWithoutWaiting() {
        QueuedProcessor processor = new QueuedProcessor(3);

        List<GenericRecord> batch = processor.poll(100);

        assertEquals(3, batch.size());
        assertEquals(0, processor.queued());
    }

    @Test
    public void recordsBeyondTheBatchSizeStayQueuedInOrder() {
        QueuedProcessor processor = new QueuedProcessor(5);

        List<GenericRecord> first = processor.poll(2);
        List<GenericRecord> second = processor.poll(2);
        List<GenericRecord> third = processor.poll(2);

        assertEquals(0, first.get(0).get("id"));
        assertEquals(1, first.get(1).get("id"));
        assertEquals(2, second.get(0).get("id"));
        assertEquals(3, second.get(1).get("id"));
        assertEquals(1, third.size());
        assertEquals(4, third.get(0).get("id"));
    }

    @Test
    public void emptyQueueGivesEmptyBatch() {
        assertTrue(new QueuedProcessor(0).poll(10).isEmpty());
    }
}
