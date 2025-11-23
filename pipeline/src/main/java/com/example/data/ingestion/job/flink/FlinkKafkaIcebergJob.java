package com.example.data.ingestion.job.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Map;

import com.example.data.ingestion.service.DataIngestionService;
import com.example.data.ingestion.service.DataIngestionServiceFactory;
import com.fasterxml.jackson.core.JsonProcessingException;

public class FlinkKafkaIcebergJob {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaIcebergJob.class);

    private static final int FIELD_KEY = 0;
    private static final int FIELD_VALUE = 1;
    private static final int NUM_FIELDS = 2;

    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        // 1) Load config
        ParameterTool paramTool = ParameterTool.fromArgs(args);
        paramTool = paramTool.mergeWith(ParameterTool.fromMap(System.getenv()));

        if (paramTool.has("config.file")) {
            paramTool = paramTool.mergeWith(ParameterTool.fromPropertiesFile(paramTool.get("config.file")));
        }
        LOG.info("Loaded job parameters: {}", paramTool.toMap());
        
        DataIngestionService dataIngestionService = DataIngestionServiceFactory.create(paramTool);

        runJob(args, paramTool, dataIngestionService);
    }

    public static void runJob(String[] args, final ParameterTool paramTool, DataIngestionService dataIngestionService) throws Exception {

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Checkpointing
        env.enableCheckpointing(60_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(10 * 60_000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30_000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().enableUnalignedCheckpoints(false);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
            CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, 10_000));
        env.getConfig().setGlobalJobParameters(paramTool);

        // Kafka config parameters
        String kafkaBrokers = paramTool.get("kafka.bootstrap.servers", "kafka:9092");
        String kafkaSourceTopic = paramTool.get("kafka.source.topic", "transactions");
        String kafkaAlertTopic = paramTool.get("kafka.alert.topic", "alerts");
        String kafkaGroupId = paramTool.get("kafka.group.id", "flink-kafka-to-iceberg-group");

        // threshold value used by processing 'high-value transaction' alerts
        double THRESHOLD_VALUE = paramTool.getDouble("THRESHOLD_VALUE", 10000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBrokers)
                .setTopics(kafkaSourceTopic)
                .setGroupId(kafkaGroupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new org.apache.flink.api.common.serialization.SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), kafkaSourceTopic);

        // Parsing raw data
        DataStream<RowData> rowDataStream = raw.flatMap((String line, Collector<RowData> out) -> {
            RowData row = parseTransaction(line);
            if (row != null) {
                out.collect(row);
            } else {
                LOG.warn("Parse error: {}", line);
            }
        }).returns(RowData.class);

        dataIngestionService.writeDataStream(rowDataStream);

        // detect high value transactions
        DataStream<String> highValueAlerts = rowDataStream
                .filter(r -> r.getDouble(FIELD_VALUE) >= THRESHOLD_VALUE)
                .map(r -> 
                    toJson(r.getString(FIELD_KEY).toString(), String.format("High-value transaction: %.2f}", r.getDouble(FIELD_VALUE))))
                .returns(Types.STRING);

        SingleOutputStreamOperator<String> burstAlerts = rowDataStream
                .keyBy(r -> r.getString(FIELD_KEY).toString())
                .window(SlidingProcessingTimeWindows.of(Time.minutes(1), Time.seconds(10)))
                .aggregate(new AggregateFunction<RowData, Integer, Integer>() {
                    @Override
                    public Integer createAccumulator() { return 0; }
                    @Override
                    public Integer add(RowData value, Integer acc) { return acc + 1; }
                    @Override
                    public Integer getResult(Integer acc) { return acc; }
                    @Override
                    public Integer merge(Integer a, Integer b) { return a + b; }
                }, new ProcessWindowFunction<Integer, String, String, TimeWindow>() {
                    @Override
                    public void process(String key,
                                        Context ctx,
                                        Iterable<Integer> counts,
                                        Collector<String> out) {
                        int count = counts.iterator().next();
                        if (count > 5) {
                            out.collect(toJson(key, String.format("Too many transactions in 1 min window: %d}", count)));
                        }
                    }
                });

        DataStream<String> allAlerts = highValueAlerts.union(burstAlerts);
        
        KafkaSink<String> alertSink = KafkaSink.<String>builder()
                .setBootstrapServers(kafkaBrokers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(kafkaAlertTopic)
                                .setValueSerializationSchema(new org.apache.flink.api.common.serialization.SimpleStringSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        allAlerts.sinkTo(alertSink).name("alerts-sink");

        env.execute("FlinkKafkaIcebergJob");
    }

    public static RowData parseTransaction(String line) {
        try {
            String[] parts = line.split(",");
            if (parts.length >= NUM_FIELDS) {
                String key = parts[FIELD_KEY].trim();
                double value = Double.parseDouble(parts[FIELD_VALUE].trim());
                GenericRowData rowData = new GenericRowData(NUM_FIELDS);
                rowData.setField(FIELD_KEY, StringData.fromString(key));
                rowData.setField(FIELD_VALUE, value);
                return rowData;
            }
        } catch (NumberFormatException e) {
            // Logging in calling FlatMap
        }
        return null;
    }

    private static String toJson(String key, String message) {
        try {
            return mapper.writeValueAsString(
                    Map.of("key", key, "message", message)
            );
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to build JSON alert", e);
        }
    }
}
