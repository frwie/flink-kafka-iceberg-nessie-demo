package com.example.data.ingestion.service;

import com.example.data.ingestion.iceberg.IcebergNessieAdapter;
import com.example.data.ingestion.iceberg.IcebergNessieService;
import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class DataIngestionServiceFactory {

    private static final Logger LOG = LoggerFactory.getLogger(DataIngestionServiceFactory.class);

    private DataIngestionServiceFactory() { }

    public static DataIngestionService create(ParameterTool params) {
        try {
            IcebergNessieService svc = new IcebergNessieService(params);
            svc.init();
            LOG.info("DataIngestionService initialized successfully");
            return new IcebergNessieAdapter(svc);
        } catch (Exception e) {
            LOG.error("Failed to initialize DataIngestionService", e);
            throw new IllegalStateException("Failed to initialize DataIngestionService", e);
        }
    }
}
