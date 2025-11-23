package com.example.data.ingestion.iceberg;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;

import com.example.data.ingestion.service.DataIngestionService;

public class IcebergNessieAdapter implements DataIngestionService, AutoCloseable {

    private final IcebergNessieService service;

    public IcebergNessieAdapter(IcebergNessieService service) {
        this.service = service;
    }

    @Override
    public void writeDataStream(DataStream<RowData> stream) {
        service.writeDataStream(stream);
    }

    @Override
    public void close() throws Exception {
        service.close();
    }
}
