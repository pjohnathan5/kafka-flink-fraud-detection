package com.fraud.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fraud.common.FraudAlert;
import com.fraud.common.Topics;
import com.fraud.common.Transaction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

import java.time.Duration;

// transactions topic -> parse -> rules -> fraud-alerts topic
public class FraudDetectionJob {
    static final double HIGH_AMOUNT_THRESHOLD = 5000.0;

    public static void main(String[] args) throws Exception {
        String bootstrap = args.length > 0 ? args[0] : "localhost:9092";

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000); // so per-card state survives a restart

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(Topics.TRANSACTIONS)
                .setGroupId("fraud-flink")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // use the tx's own timestamp, allow 2s out of order
        DataStream<Transaction> transactions = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-transactions")
                .flatMap(new ParseTransaction())
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                                .withTimestampAssigner((t, ts) -> t.timestamp));

        // high amount - no state needed
        DataStream<FraudAlert> highAmount = transactions
                .filter(t -> t.amount > HIGH_AMOUNT_THRESHOLD)
                .map(t -> FraudAlert.of(t, "HIGH_AMOUNT",
                        String.format("Amount %.2f exceeds %.2f", t.amount, HIGH_AMOUNT_THRESHOLD)));

        // velocity + geo hop - need per-card state
        DataStream<FraudAlert> stateful = transactions
                .keyBy(t -> t.cardId)
                .process(new CardRulesFunction());

        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(Topics.ALERTS)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        highAmount.union(stateful)
                .map(new ToJson())
                .sinkTo(sink);

        env.execute("fraud-detection");
    }

    // skip bad JSON instead of killing the job
    static class ParseTransaction implements FlatMapFunction<String, Transaction> {
        private transient ObjectMapper mapper;

        @Override
        public void flatMap(String json, Collector<Transaction> out) {
            if (mapper == null) mapper = new ObjectMapper();
            try {
                out.collect(mapper.readValue(json, Transaction.class));
            } catch (Exception e) {
                // ignore
            }
        }
    }

    static class ToJson implements org.apache.flink.api.common.functions.MapFunction<FraudAlert, String> {
        private transient ObjectMapper mapper;

        @Override
        public String map(FraudAlert alert) throws Exception {
            if (mapper == null) mapper = new ObjectMapper();
            return mapper.writeValueAsString(alert);
        }
    }
}
