package com.example.data.ingestion.service;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;

public interface DataIngestionService {
    void writeDataStream(DataStream<RowData> stream);
}
