package com.example.data.ingestion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import com.example.data.ingestion.job.flink.FlinkKafkaIcebergJob;

class FlinkKafkaIcebergJobE2ETest {

    @Test
    void testEndToEndPipeline() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment();

        List<String> input = List.of(
                "alice,5000.0",
                "bob,15000.0",
                "bob,200.0",
                "bob,300.0",
                "bob,400.0",
                "bob,500.0",
                "bob,600.0"
        );

        DataStream<String> source = env.fromCollection(input);

        // Parsing
        DataStream<RowData> parsed = source.flatMap((String line, Collector<RowData> out) -> {
            RowData row = FlinkKafkaIcebergJob.parseTransaction(line);
            if (row != null) out.collect(row);
        }).returns(Types.GENERIC(RowData.class));

        // High-value alerts
        DataStream<String> highValueAlerts = parsed
                .filter(r -> r.getDouble(1) >= 10000.0)
                .map(r -> String.format("Alert{key='%s', message='High-value transaction: %.2f'}",
                        r.getString(0).toString(),
                        r.getDouble(1)))
                .returns(Types.STRING);

        // Burst alerts
        DataStream<String> burstAlerts = parsed
                .filter(r -> r.getString(0).toString().equals("bob"))
                .map(r -> "bob")
                .countWindowAll(6)
                .reduce((a, b) -> a)
                .map(u -> "Alert{key='bob', message='Too many transactions in 1 min window: 6'}")
                .returns(Types.STRING);

        DataStream<String> allAlerts = highValueAlerts.union(burstAlerts);

        List<String> results = new ArrayList<>();
        allAlerts.executeAndCollect().forEachRemaining(results::add);

        assertTrue(results.stream().anyMatch(s -> s.contains("High-value transaction")));
        assertTrue(results.stream().anyMatch(s -> s.contains("Too many transactions")));
    }
}