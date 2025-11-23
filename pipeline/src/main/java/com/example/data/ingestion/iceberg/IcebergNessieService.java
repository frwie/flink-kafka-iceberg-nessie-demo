package com.example.data.ingestion.iceberg;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.projectnessie.client.NessieClientBuilder;
import org.projectnessie.client.api.NessieApiV2;
import org.projectnessie.model.Branch;
import org.projectnessie.model.Reference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Service that encapsulates Iceberg + Nessie interactions.
 *
 * Lifecycle:
 *  - Construct with ParameterTool
 *  - call init() once
 *  - use writeDataStream(...) to attach sinks
 *  - call close() when shutting down
 *
 * Notes:
 *  - This class keeps CatalogLoader instances for reuse (per ref)
 *  - TableLoader is created for the import branch and left for Flink to open/close
 */
public class IcebergNessieService implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergNessieService.class);

    private final String warehouse;
    private final String nessieUri;
    private final String s3Endpoint;
    private final String s3Region;
    private final String s3AccessKey;
    private final String s3SecretKey;
    private final boolean s3PathStyle;

    private CatalogLoader mainCatalogLoader;
    private CatalogLoader importCatalogLoader;
    private TableLoader tableLoader;
    private NessieApiV2 nessieClient;

    private final Object initLock = new Object();
    private volatile boolean initialized = false;

    private final String COLUMN_NAME_1="key";
    private final String COLUMN_NAME_2="value";

    public IcebergNessieService(ParameterTool params) {
        Objects.requireNonNull(params, "ParameterTool must not be null");
        this.nessieUri = params.get("nessie.uri", "http://nessie:19120/api/v2");
        this.warehouse = params.get("iceberg.warehouse", "s3://nessie-bucket/warehouse");
        this.s3Endpoint = params.get("s3.endpoint", "http://minio:9000");
        this.s3Region = params.get("s3.region", "us-east-1");
        this.s3AccessKey = params.get("AWS_ACCESS_KEY_ID", params.get("s3.access-key"));
        this.s3SecretKey = params.get("AWS_SECRET_ACCESS_KEY", params.get("s3.secret-key"));
        this.s3PathStyle = Boolean.parseBoolean(params.get("s3.path-style-access", "true"));
    }

    /**
     * Initialize the service. Idempotent.
     */
    public void init() throws Exception {
        if (initialized) {
            LOG.debug("IcebergNessieService already initialized, skipping.");
            return;
        }
        synchronized (initLock) {
            if (initialized) {
                return;
            }

            LOG.info("Initializing IcebergNessieService (Nessie: {}, warehouse: {})", nessieUri, warehouse);

            // create single Nessie client for reuse
            this.nessieClient = NessieClientBuilder
                    .createClientBuilder(null, null)
                    .withUri(nessieUri)
                    .build(NessieApiV2.class);

            // create CatalogLoaders (reused)
            this.mainCatalogLoader = buildCatalogLoader("main");
            this.importCatalogLoader = buildCatalogLoader("import");

            // ensure namespace and table exist in main branch
            Catalog mainCatalog = this.mainCatalogLoader.loadCatalog();
            ensureNamespaceExists(mainCatalog, "db");
            ensureTableExists(mainCatalog, TableIdentifier.of("db", "transactions"));

            // create import branch if missing
            createBranchIfMissing("main", "import");

            // create table loader for import branch (Flink will open/close it in operator lifecycle)
            this.tableLoader = TableLoader.fromCatalog(this.importCatalogLoader, TableIdentifier.of("db", "transactions"));

            this.initialized = true;
            LOG.info("IcebergNessieService initialization complete.");
        }
    }

    /**
     * Attach a Flink sink for RowData using the configured TableLoader.
     * The Flink runtime will manage opening/closing of the loader.
     */
    public void writeDataStream(DataStream<RowData> rowDataStream) {
        if (!initialized) {
            throw new IllegalStateException("Service not initialized. Call init() first.");
        }
        Objects.requireNonNull(rowDataStream, "rowDataStream must not be null");
        FlinkSink.forRowData(rowDataStream)
                .tableLoader(this.tableLoader)
                .append();
    }

    /**
     * Build a CatalogLoader configured for a Nessie ref.
     */
    private CatalogLoader buildCatalogLoader(String ref) {
        Map<String, String> props = new HashMap<>();
        props.put("uri", this.nessieUri);
        props.put("ref", ref);
        props.put("warehouse", this.warehouse);
        props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("authentication.type", "NONE");
        props.put("s3.endpoint", this.s3Endpoint);
        props.put("s3.region", this.s3Region);
        props.put("s3.path-style-access", Boolean.toString(this.s3PathStyle));
        props.put("s3.access-key", this.s3AccessKey != null ? this.s3AccessKey : "");
        props.put("s3.secret-key", this.s3SecretKey != null ? this.s3SecretKey : "");

        Configuration hadoopConf = new Configuration();
        // Only set minimal S3A props for Hadoop-based access if needed
        hadoopConf.set("fs.s3a.endpoint", this.s3Endpoint);
        hadoopConf.setBoolean("fs.s3a.path.style.access", this.s3PathStyle);
        if (this.s3AccessKey != null) {
            hadoopConf.set("fs.s3a.access.key", this.s3AccessKey);
            hadoopConf.set("fs.s3a.secret.key", this.s3SecretKey != null ? this.s3SecretKey : "");
            hadoopConf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
        }

        return CatalogLoader.custom(
                "nessie",
                props,
                hadoopConf,
                "org.apache.iceberg.nessie.NessieCatalog"
        );
    }

    private void ensureNamespaceExists(Catalog catalog, String... namespaceParts) {
        Namespace ns = Namespace.of(namespaceParts);
        if (catalog instanceof SupportsNamespaces supportsNamespaces) {
            try {
                supportsNamespaces.createNamespace(ns, new HashMap<>());
                LOG.info("Created namespace {}", ns);
            } catch (AlreadyExistsException e) {
                LOG.debug("Namespace {} already exists", ns);
            } catch (UnsupportedOperationException e) {
                LOG.warn("Catalog does not support createNamespace for {}", ns);
            }
        } else {
            LOG.warn("Catalog does not implement SupportsNamespaces, namespace creation skipped for {}", ns);
        }
    }

    private void ensureTableExists(Catalog catalog, TableIdentifier tableId) {
        try {
            if (!catalog.tableExists(tableId)) {
                Schema schema = new Schema(
                        Types.NestedField.required(1, COLUMN_NAME_1, Types.StringType.get()),
                        Types.NestedField.required(2, COLUMN_NAME_2, Types.DoubleType.get())
                );
                PartitionSpec spec = PartitionSpec.unpartitioned();
                catalog.createTable(tableId, schema, spec);
                LOG.info("Created Iceberg table: {}", tableId);
            } else {
                LOG.info("Iceberg table {} already exists", tableId);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to ensure table exists: " + tableId, e);
        }
    }

    /**
     * Create branch newBranchName from baseBranch if it does not exist.
     */
    public Branch createBranchIfMissing(String baseBranch, String newBranchName) throws Exception {
        Objects.requireNonNull(nessieClient, "Nessie client must be initialized");
        // check existing
        boolean present = nessieClient.getAllReferences().stream()
                .anyMatch(r -> r.getName().equals(newBranchName));
        if (present) {
            LOG.info("Branch '{}' already exists", newBranchName);
            // safe cast since getAllReferences returns Reference
            Reference existing = nessieClient.getReference().refName(newBranchName).get();
            if (existing == null) {
                throw new IllegalStateException("Reference for branch '" + newBranchName + "' not found.");
            }
            return (existing instanceof Branch) ? (Branch) existing : Branch.of(newBranchName, existing.getHash());
        }

        Reference baseRef = nessieClient.getReference().refName(baseBranch).get();
        String baseHash = baseRef.getHash();
        Branch branch = Branch.of(newBranchName, baseHash);
        nessieClient.createReference().reference(branch).create();
        LOG.info("Created branch '{}' from '{}'", newBranchName, baseBranch);
        return branch;
    }

    @Override
    public void close() throws Exception {
        LOG.info("Closing IcebergNessieService");
        // close tableLoader if Flink hasn't opened it (best-effort)
        try {
            if (tableLoader != null && tableLoader.isOpen()) {
                tableLoader.close();
            }
        } catch (IOException e) {
            LOG.warn("Error while closing TableLoader", e);
        }

        // close CatalogLoaders - CatalogLoader does not expose close API; if necessary, unload catalogs
        // close Nessie client
        try {
            if (nessieClient != null) {
                nessieClient.close();
            }
        } catch (Exception e) {
            LOG.warn("Error closing Nessie client", e);
        }
    }
}
