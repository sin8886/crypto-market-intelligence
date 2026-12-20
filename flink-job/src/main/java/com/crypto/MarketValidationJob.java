package com.crypto;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public final class MarketValidationJob {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final OutputTag<String> BAD = new OutputTag<>("quarantine") {};
    private static final OutputTag<String> DUPLICATE = new OutputTag<>("duplicate-trades") {};
    private static final OutputTag<String> TOO_LATE = new OutputTag<>("outside-correction-horizon") {};
    private static final long WINDOW_SECONDS = 10L;
    private static final long LATE_CORRECTION_SECONDS = 60L;

    public static void main(String[] args) throws Exception {
        String brokers = arg(args, "--brokers", "kafka:29092");
        String group = arg(args, "--group", "flink-market-validation-v1");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000L);
        CheckpointConfig checkpoints = env.getCheckpointConfig();
        checkpoints.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        checkpoints.setCheckpointTimeout(60_000L);
        checkpoints.setMinPauseBetweenCheckpoints(5_000L);
        checkpoints.setTolerableCheckpointFailureNumber(3);
        checkpoints.enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                20, org.apache.flink.api.common.time.Time.seconds(5)));

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics("market.depth.raw", "market.trade.raw", "market.book.state")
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
        SingleOutputStreamOperator<String> deduplicated = valid
                .keyBy(MarketValidationJob::symbol)
                .process(new DeduplicateTrades());
        DataStream<String> quarantine = valid.getSideOutput(BAD)
                .union(deduplicated.getSideOutput(DUPLICATE));
        deduplicated.sinkTo(sink(brokers, "market.events.valid", "valid-events"))
                .name("valid-events-kafka-sink");

        DataStream<String> trades = deduplicated.filter(MarketValidationJob::isTrade);
        SingleOutputStreamOperator<String> eventAggregates = trades.keyBy(MarketValidationJob::symbol)
                .window(TumblingEventTimeWindows.of(Time.seconds(WINDOW_SECONDS)))
                .allowedLateness(Time.seconds(LATE_CORRECTION_SECONDS))
                .sideOutputLateData(TOO_LATE)
                .aggregate(new TradeAggregate(), new TradeWindowSummary("event_time"))
                .name("event-time-trade-aggregate");
        eventAggregates.sinkTo(sink(brokers, "market.trade.aggregate", "event-trades"))
                .name("event-time-trade-aggregate-sink");
        DataStream<String> outsideCorrectionHorizon = eventAggregates.getSideOutput(TOO_LATE)
                .map(MarketValidationJob::lateWindowQuarantine);
        quarantine.union(outsideCorrectionHorizon)
                .sinkTo(sink(brokers, "market.quarantine.raw", "quarantine"))
                .name("quarantine-kafka-sink");
        trades.keyBy(MarketValidationJob::symbol)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(WINDOW_SECONDS)))
                .aggregate(new TradeAggregate(), new TradeWindowSummary("processing_time"))
                .sinkTo(sink(brokers, "market.trade.aggregate", "processing-trades"))
                .name("processing-time-trade-aggregate-sink");
        deduplicated.filter(MarketValidationJob::isBookState)
                .map(MarketValidationJob::bookMetrics)
                .sinkTo(sink(brokers, "market.metrics", "book-metrics"))
                .name("trusted-book-metrics-sink");
        env.execute("market-schema-validation");
    }

    private static KafkaSink<String> sink(String brokers, String topic, String sinkName) {
        Properties producerConfig = new Properties();
        // Kafka's default transaction.max.timeout.ms is 15 minutes. Keep the
        // producer timeout below that broker limit while covering checkpoints.
        producerConfig.setProperty("transaction.timeout.ms", "600000");
        return KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setDeliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("market-validation-v1-" + sinkName + "-")
                .setKafkaProducerConfig(producerConfig)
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
            JsonNode event = JSON.readTree(raw);
            if (event.path("event_type").asText().equals("book.state")
                    && event.path("state").asText().equals("synchronized")) {
                return Instant.parse(event.path("generated_at").asText()).toEpochMilli();
            }
            long exchangeTime = event.path("E").asLong(-1L);
            if (exchangeTime > 0) return exchangeTime;
        } catch (Exception ignored) {
            // Invalid records are still passed to the validator and quarantined there.
        }
        // Invalid records must not advance the event-time watermark.
        return 0L;
    }

    private static String symbol(String raw) {
        try {
            JsonNode event = JSON.readTree(raw);
            return event.path("s").asText(event.path("symbol").asText("unknown"));
        } catch (Exception error) {
            return "unknown";
        }
    }

    private static boolean isTrade(String raw) {
        try {
            return JSON.readTree(raw).path("e").asText().equals("trade");
        } catch (Exception error) {
            return false;
        }
    }

    private static String lateWindowQuarantine(String raw) {
        try {
            JsonNode event = JSON.readTree(raw);
            ObjectNode bad = JSON.createObjectNode();
            bad.put("reason_code", "LATE_EVENT");
            bad.put("error", "OUTSIDE_CORRECTION_HORIZON");
            bad.put("symbol", event.path("s").asText(""));
            bad.put("trade_id", event.path("t").asLong());
            bad.put("exchange_event_time", Instant.ofEpochMilli(event.path("E").asLong()).toString());
            bad.put("received_at", Instant.now().toString());
            bad.put("correction_horizon_seconds", LATE_CORRECTION_SECONDS);
            bad.put("raw_payload", raw);
            return JSON.writeValueAsString(bad);
        } catch (Exception error) {
            return "{\"reason_code\":\"LATE_EVENT\",\"error\":\"INVALID_LATE_RECORD\"}";
        }
    }

    private static boolean isBookState(String raw) {
        try {
            return JSON.readTree(raw).path("event_type").asText().equals("book.state");
        } catch (Exception error) {
            return false;
        }
    }

    private static String bookMetrics(String raw) throws Exception {
        JsonNode snapshot = JSON.readTree(raw);
        var bids = levels(snapshot.path("bids"), true);
        var asks = levels(snapshot.path("asks"), false);
        var bestBid = bids.get(0);
        var bestAsk = asks.get(0);
        BigDecimal bidDepth = bids.stream().limit(20).map(Level::quantity)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        BigDecimal askDepth = asks.stream().limit(20).map(Level::quantity)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        BigDecimal depthTotal = bidDepth.add(askDepth);
        BigDecimal imbalance = bidDepth.subtract(askDepth).divide(depthTotal, java.math.MathContext.DECIMAL128);
        BigDecimal spread = bestAsk.price().subtract(bestBid.price());
        BigDecimal midPrice = bestAsk.price().add(bestBid.price()).divide(BigDecimal.valueOf(2));
        BigDecimal microprice = bestAsk.price().multiply(bestBid.quantity())
                .add(bestBid.price().multiply(bestAsk.quantity()))
                .divide(bestBid.quantity().add(bestAsk.quantity()), java.math.MathContext.DECIMAL128);

        ObjectNode metrics = JSON.createObjectNode();
        metrics.put("metric_type", "trusted_book_snapshot");
        metrics.put("symbol", snapshot.path("symbol").asText());
        metrics.put("book_version", snapshot.path("version").asLong());
        metrics.put("update_id", snapshot.path("update_id").asLong());
        metrics.put("generated_at", snapshot.path("generated_at").asText());
        metrics.put("received_at", Instant.now().toString());
        metrics.put("best_bid_price", bestBid.price().toPlainString());
        metrics.put("best_bid_quantity", bestBid.quantity().toPlainString());
        metrics.put("best_ask_price", bestAsk.price().toPlainString());
        metrics.put("best_ask_quantity", bestAsk.quantity().toPlainString());
        metrics.put("spread", spread.toPlainString());
        metrics.put("mid_price", midPrice.toPlainString());
        metrics.put("bid_depth", bidDepth.toPlainString());
        metrics.put("ask_depth", askDepth.toPlainString());
        metrics.put("depth_imbalance", imbalance.toPlainString());
        metrics.put("microprice", microprice.toPlainString());
        return JSON.writeValueAsString(metrics);
    }

    private static java.util.List<Level> levels(JsonNode rows, boolean bids) {
        if (!rows.isArray() || rows.isEmpty()) {
            throw new IllegalArgumentException("Trusted book snapshot requires nonempty levels");
        }
        java.util.List<Level> parsed = new java.util.ArrayList<>();
        for (JsonNode row : rows) {
            if (!row.isArray() || row.size() != 2 || !row.get(0).isTextual() || !row.get(1).isTextual()) {
                throw new IllegalArgumentException("Invalid book level");
            }
            BigDecimal price = new BigDecimal(row.get(0).asText());
            BigDecimal quantity = new BigDecimal(row.get(1).asText());
            if (price.signum() <= 0 || quantity.signum() <= 0) {
                throw new IllegalArgumentException("Invalid book price or quantity");
            }
            parsed.add(new Level(price, quantity));
        }
        parsed.sort(bids
                ? java.util.Comparator.comparing(Level::price).reversed()
                : java.util.Comparator.comparing(Level::price));
        return parsed;
    }

    private record Level(BigDecimal price, BigDecimal quantity) {}

    private static final class ValidateEvent extends ProcessFunction<String, String> {
        private transient Counter lateEvents;
        private transient Counter invalidEvents;

        @Override
        public void open(Configuration parameters) {
            lateEvents = getRuntimeContext().getMetricGroup().counter("late_events");
            invalidEvents = getRuntimeContext().getMetricGroup().counter("invalid_events");
        }

        @Override
        public void processElement(String raw, Context context, Collector<String> out) {
            String reason = validate(raw);
            long receivedAt = System.currentTimeMillis();
            long timestamp = context.timestamp() == null ? -1L : context.timestamp();
            long watermark = context.timerService().currentWatermark();
            if (reason != null) {
                if (reason.equals("LATE_EVENT")) lateEvents.inc();
                else invalidEvents.inc();
                quarantine(context, raw, reason, timestamp, receivedAt, watermark);
                return;
            }
            try {
                JsonNode parsed = JSON.readTree(raw);
                boolean trade = parsed.path("e").asText().equals("trade");
                if (timestamp <= watermark && (!trade || outsideCorrectionHorizon(timestamp, watermark))) {
                    lateEvents.inc();
                    quarantine(context, raw, "LATE_EVENT", timestamp, receivedAt, watermark);
                    return;
                }
                ObjectNode event = (ObjectNode) parsed;
                event.put("exchange_event_time", Instant.ofEpochMilli(timestamp).toString());
                event.put("received_at", Instant.ofEpochMilli(receivedAt).toString());
                out.collect(JSON.writeValueAsString(event));
            } catch (Exception serializationError) {
                quarantine(context, raw, "SERIALIZATION_ERROR", timestamp, receivedAt, watermark);
            }
        }

        private boolean outsideCorrectionHorizon(long timestamp, long watermark) {
            long windowStart = Math.floorDiv(timestamp, WINDOW_SECONDS * 1000L)
                    * WINDOW_SECONDS * 1000L;
            long cleanupTime = windowStart + WINDOW_SECONDS * 1000L - 1L
                    + LATE_CORRECTION_SECONDS * 1000L;
            return cleanupTime <= watermark;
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
                String symbol = event.path("s").asText(event.path("symbol").asText());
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
                if (event.path("event_type").asText().equals("book.state")) {
                    if (!symbol.equals("BTCUSDT") && !symbol.equals("ETHUSDT")) return "INVALID_SYMBOL";
                    if (!event.path("state").asText().equals("synchronized")) return "UNTRUSTED_BOOK_STATE";
                    if (!event.path("version").canConvertToLong()
                            || !event.path("update_id").canConvertToLong()) return "INVALID_BOOK_VERSION";
                    if (!event.path("generated_at").isTextual()) return "INVALID_BOOK_TIME";
                    try {
                        Instant.parse(event.path("generated_at").asText());
                        var bids = levels(event.path("bids"), true);
                        var asks = levels(event.path("asks"), false);
                        if (bids.get(0).price().compareTo(asks.get(0).price()) >= 0) {
                            return "CROSSED_BOOK_STATE";
                        }
                    } catch (Exception error) {
                        return "INVALID_BOOK_LEVELS_OR_TIME";
                    }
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

    private static final class DeduplicateTrades extends KeyedProcessFunction<String, String, String> {
        private transient MapState<Long, Boolean> seenTradeIds;
        private transient Counter duplicates;

        @Override
        public void open(Configuration parameters) {
            duplicates = getRuntimeContext().getMetricGroup().counter("duplicate_trades");
            StateTtlConfig ttl = StateTtlConfig.newBuilder(org.apache.flink.api.common.time.Time.hours(24))
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .build();
            MapStateDescriptor<Long, Boolean> descriptor =
                    new MapStateDescriptor<>("seen-trade-ids", Long.class, Boolean.class);
            descriptor.enableTimeToLive(ttl);
            seenTradeIds = getRuntimeContext().getMapState(descriptor);
        }

        @Override
        public void processElement(String raw, Context context, Collector<String> out) throws Exception {
            JsonNode event = JSON.readTree(raw);
            if (!event.path("e").asText().equals("trade")) {
                out.collect(raw);
                return;
            }
            long tradeId = event.path("t").asLong();
            if (seenTradeIds.contains(tradeId)) {
                duplicates.inc();
                ObjectNode duplicate = JSON.createObjectNode();
                duplicate.put("reason_code", "DUPLICATE_TRADE");
                duplicate.put("error", "DUPLICATE_TRADE");
                duplicate.put("symbol", event.path("s").asText());
                duplicate.put("trade_id", tradeId);
                duplicate.put("received_at", event.path("received_at").asText());
                duplicate.put("exchange_event_time", event.path("exchange_event_time").asText());
                duplicate.put("raw_payload", raw);
                context.output(DUPLICATE, JSON.writeValueAsString(duplicate));
                return;
            }
            seenTradeIds.put(tradeId, true);
            out.collect(raw);
        }
    }

    private static final class TradeAccumulator implements Serializable {
        private static final long serialVersionUID = 1L;
        private long tradeCount;
        private BigDecimal baseQuantity = BigDecimal.ZERO;
        private BigDecimal quoteVolume = BigDecimal.ZERO;
        private BigDecimal buyAggressorQuantity = BigDecimal.ZERO;
        private BigDecimal sellAggressorQuantity = BigDecimal.ZERO;
    }

    private static final class TradeAggregate
            implements AggregateFunction<String, TradeAccumulator, TradeAccumulator> {
        @Override
        public TradeAccumulator createAccumulator() {
            return new TradeAccumulator();
        }

        @Override
        public TradeAccumulator add(String raw, TradeAccumulator accumulator) {
            try {
                JsonNode trade = JSON.readTree(raw);
                BigDecimal price = new BigDecimal(trade.path("p").asText());
                BigDecimal quantity = new BigDecimal(trade.path("q").asText());
                accumulator.tradeCount++;
                accumulator.baseQuantity = accumulator.baseQuantity.add(quantity);
                accumulator.quoteVolume = accumulator.quoteVolume.add(price.multiply(quantity));
                if (trade.path("m").asBoolean()) {
                    accumulator.sellAggressorQuantity = accumulator.sellAggressorQuantity.add(quantity);
                } else {
                    accumulator.buyAggressorQuantity = accumulator.buyAggressorQuantity.add(quantity);
                }
            } catch (Exception error) {
                throw new IllegalArgumentException("Validated trade could not be aggregated", error);
            }
            return accumulator;
        }

        @Override
        public TradeAccumulator getResult(TradeAccumulator accumulator) {
            return accumulator;
        }

        @Override
        public TradeAccumulator merge(TradeAccumulator left, TradeAccumulator right) {
            left.tradeCount += right.tradeCount;
            left.baseQuantity = left.baseQuantity.add(right.baseQuantity);
            left.quoteVolume = left.quoteVolume.add(right.quoteVolume);
            left.buyAggressorQuantity = left.buyAggressorQuantity.add(right.buyAggressorQuantity);
            left.sellAggressorQuantity = left.sellAggressorQuantity.add(right.sellAggressorQuantity);
            return left;
        }
    }

    private static final class TradeWindowSummary
            extends ProcessWindowFunction<TradeAccumulator, String, String, TimeWindow> {
        private final String windowType;

        private TradeWindowSummary(String windowType) {
            this.windowType = windowType;
        }

        @Override
        public void process(
                String symbol,
                Context context,
                Iterable<TradeAccumulator> aggregates,
                Collector<String> out) throws Exception {
            TradeAccumulator aggregate = aggregates.iterator().next();
            ObjectNode result = JSON.createObjectNode();
            result.put("window_type", windowType);
            result.put("symbol", symbol);
            result.put("window_start", Instant.ofEpochMilli(context.window().getStart()).toString());
            result.put("window_end", Instant.ofEpochMilli(context.window().getEnd()).toString());
            ValueState<Long> revisionState = context.windowState().getState(
                    new ValueStateDescriptor<>("window-revision-" + windowType, Long.class));
            long revision = revisionState.value() == null ? 1L : revisionState.value() + 1L;
            revisionState.update(revision);
            result.put("window_revision", revision);
            result.put("trade_count", aggregate.tradeCount);
            result.put("base_quantity", aggregate.baseQuantity.toPlainString());
            result.put("quote_volume", aggregate.quoteVolume.toPlainString());
            result.put("buy_aggressor_quantity", aggregate.buyAggressorQuantity.toPlainString());
            result.put("sell_aggressor_quantity", aggregate.sellAggressorQuantity.toPlainString());
            BigDecimal delta = aggregate.buyAggressorQuantity.subtract(aggregate.sellAggressorQuantity);
            ValueStateDescriptor<String> descriptor = new ValueStateDescriptor<>(
                    "cvd-" + windowType, String.class);
            ValueState<String> cvdState = context.globalState().getState(descriptor);
            ValueState<String> priorWindowDeltaState = context.windowState().getState(
                    new ValueStateDescriptor<>("window-delta-" + windowType, String.class));
            BigDecimal priorWindowDelta = new BigDecimal(
                    priorWindowDeltaState.value() == null ? "0" : priorWindowDeltaState.value());
            BigDecimal cvd = new BigDecimal(cvdState.value() == null ? "0" : cvdState.value())
                    .subtract(priorWindowDelta)
                    .add(delta);
            cvdState.update(cvd.toPlainString());
            priorWindowDeltaState.update(delta.toPlainString());
            result.put("delta_quantity", delta.toPlainString());
            result.put("cvd", cvd.toPlainString());
            out.collect(JSON.writeValueAsString(result));
        }
    }
}
