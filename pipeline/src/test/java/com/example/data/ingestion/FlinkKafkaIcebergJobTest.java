package com.example.data.ingestion;

import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.example.data.ingestion.job.flink.FlinkKafkaIcebergJob;


class FlinkKafkaIcebergJobTest {

    @Test
    void testParseTransaction_validLine() {
        String line = "user1,123.45";
        RowData row = FlinkKafkaIcebergJob.parseTransaction(line);
        assertNotNull(row);
        assertEquals("user1", row.getString(0).toString());
        assertEquals(123.45, row.getDouble(1), 0.0001);
    }

    @Test
    void testParseTransaction_invalidAmount() {
        String line = "user2,notanumber";
        RowData row = FlinkKafkaIcebergJob.parseTransaction(line);
        assertNull(row);
    }

    @Test
    void testParseTransaction_missingFields() {
        String line = "user3";
        RowData row = FlinkKafkaIcebergJob.parseTransaction(line);
        assertNull(row);
    }

    @Test
    void testParseTransaction_extraFields() {
        String line = "user4,99.99,extra";
        RowData row = FlinkKafkaIcebergJob.parseTransaction(line);
        assertNotNull(row);
        assertEquals("user4", row.getString(0).toString());
        assertEquals(99.99, row.getDouble(1), 0.0001);
    }
}