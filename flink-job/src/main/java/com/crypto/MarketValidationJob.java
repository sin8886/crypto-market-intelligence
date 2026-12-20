package com.crypto;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public final class MarketValidationJob {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final OutputTag<String> BAD = new OutputTag<>("quarantine") {};

    public static void main(String[] args) throws Exception {
        String brokers = arg(args, "--brokers", "kafka:29092");
        String group = arg(args, "--group", "flink-market-validation-v1");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000L);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics("market.depth.raw", "market.trade.raw")
                .setGroupId(group)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        SingleOutputStreamOperator<String> valid = env.fromSource(
                        source,
                        WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner(MarketValidationJob::eventTime)
                                .withIdleness(Duration.ofSeconds(1)),
                        "market-kafka-source")
                .process(new ValidateEvent());
        DataStream<String> quarantine = valid.getSideOutput(BAD);
        valid.sinkTo(sink(brokers, "market.events.valid")).name("valid-events-kafka-sink");
        quarantine.sinkTo(sink(brokers, "market.quarantine.raw")).name("quarantine-kafka-sink");
        env.execute("market-schema-validation");
    }

    private static KafkaSink<String> sink(String brokers, String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
    }

    private static String arg(String[] args, String name, String fallback) {
        for (int i = 0; i + 1 < args.length; i++) {
            if (name.equals(args[i])) return args[i + 1];
        }
        return fallback;
    }

    private static long eventTime(String raw, long kafkaTimestamp) {
        try {
            long exchangeTime = JSON.readTree(raw).path("E").asLong(-1L);
            if (exchangeTime > 0) return exchangeTime;
        } catch (Exception ignored) {
            // Invalid records are still passed to the validator and quarantined there.
        }
        // Invalid records must not advance the event-time watermark.
        return 0L;
    }

    private static final class ValidateEvent extends ProcessFunction<String, String> {
        @Override
        public void processElement(String raw, Context context, Collector<String> out) {
            String reason = validate(raw);
            long receivedAt = System.currentTimeMillis();
            long timestamp = context.timestamp() == null ? -1L : context.timestamp();
            long watermark = context.timerService().currentWatermark();
            if (reason != null) {
                quarantine(context, raw, reason, timestamp, receivedAt, watermark);
                return;
            }
            try {
                if (timestamp <= watermark) {
                    quarantine(context, raw, "LATE_EVENT", timestamp, receivedAt, watermark);
                    return;
                }
                ObjectNode event = (ObjectNode) JSON.readTree(raw);
                event.put("exchange_event_time", Instant.ofEpochMilli(timestamp).toString());
                event.put("received_at", Instant.ofEpochMilli(receivedAt).toString());
                out.collect(JSON.writeValueAsString(event));
            } catch (Exception serializationError) {
                quarantine(context, raw, "SERIALIZATION_ERROR", timestamp, receivedAt, watermark);
            }
        }

        private void quarantine(
                Context context,
                String raw,
                String reason,
                long timestamp,
                long receivedAt,
                long watermark) {
            try {
                ObjectNode bad = JSON.createObjectNode();
                bad.put("reason_code", reason);
                bad.put("error", reason);
                if (timestamp > 0) {
                    bad.put("exchange_event_time", Instant.ofEpochMilli(timestamp).toString());
                }
                bad.put("received_at", Instant.ofEpochMilli(receivedAt).toString());
                if (watermark > Long.MIN_VALUE) bad.put("watermark_ms", watermark);
                bad.put("raw_payload", raw);
                context.output(BAD, JSON.writeValueAsString(bad));
            } catch (Exception serializationError) {
                context.output(BAD, "{\"reason_code\":\"QUARANTINE_SERIALIZATION_ERROR\"}");
            }
        }

        private String validate(String raw) {
            try {
                JsonNode event = JSON.readTree(raw);
                if (event == null || !event.isObject()) return "INVALID_EVENT_SHAPE";
                String type = event.path("e").asText();
                String symbol = event.path("s").asText();
                if (!symbol.equals("BTCUSDT") && !symbol.equals("ETHUSDT")) return "INVALID_SYMBOL";
                if (type.equals("trade")) {
                    if (!event.path("t").canConvertToLong() || !event.path("E").canConvertToLong()
                            || !event.path("T").canConvertToLong()) return "INVALID_TRADE_IDS_OR_TIME";
                    if (!decimalString(event.path("p")) || !decimalString(event.path("q"))) return "INVALID_TRADE_DECIMAL";
                    if (!event.path("m").isBoolean()) return "INVALID_TRADE_SIDE_FLAG";
                    return null;
                }
                if (type.equals("depthUpdate")) {
                    if (!event.path("U").canConvertToLong() || !event.path("u").canConvertToLong()
                            || !event.path("E").canConvertToLong()) return "INVALID_DEPTH_IDS_OR_TIME";
                    if (!event.path("b").isArray() || !event.path("a").isArray()) return "INVALID_DEPTH_LEVELS";
                    return null;
                }
                return "UNSUPPORTED_EVENT_TYPE";
            } catch (Exception error) {
                return "INVALID_JSON";
            }
        }

        private boolean decimalString(JsonNode node) {
            if (!node.isTextual()) return false;
            try {
                return Double.isFinite(Double.parseDouble(node.asText()));
            } catch (NumberFormatException error) {
                return false;
            }
        }
    }
}
