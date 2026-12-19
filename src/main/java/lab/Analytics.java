package lab;

import static lab.Events.*;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;

final class Analytics {
    static final String APP_ID = "orders-realtime";
    static final String ORDERS = "orders";
    static final String CANCELLATIONS = "cancellations";
    static final String CITIES = "cities";
    static final String WINDOWS = "analytics.orders_per_city";
    static final String CANCELLED = "analytics.cancelled_after_payment";
    static final String BOOTSTRAP = System.getenv().getOrDefault("BOOTSTRAP_SERVERS", "kafka:9092");

    private static final Duration MINUTE = Duration.ofMinutes(1);
    private static final Duration GRACE = Duration.ofMinutes(2);

    private Analytics() {}

    static Topology topology() {
        var builder = new StreamsBuilder();
        var keySerde = Serdes.String();
        var orderSerde = Json.serde(Order.class);
        var cancelSerde = Json.serde(Cancellation.class);
        GlobalKTable<String, City> cities = builder.globalTable(CITIES, Consumed.with(keySerde, Json.serde(City.class)),
                Materialized.<String, City, KeyValueStore<Bytes, byte[]>>as("city-directory"));
        KStream<String, Order> orders = builder.stream(ORDERS, Consumed.with(keySerde, orderSerde)
                .withTimestampExtractor((record, time) ->
                        record.value() instanceof Order order ? order.timestamp() : record.timestamp()));
        KStream<String, Cancellation> cancellations = builder.stream(CANCELLATIONS,
                Consumed.with(keySerde, cancelSerde).withTimestampExtractor((record, time) ->
                        record.value() instanceof Cancellation cancel ? cancel.timestamp() : record.timestamp()));

        var enriched = orders.filter((city, order) -> city != null && order != null)
                .leftJoin(cities, (city, order) -> city, (city, order, entry) ->
                        new EnrichedOrder(city, entry == null ? city : entry.name(), order));
        var grouped = enriched.groupByKey(Grouped.with(keySerde, Json.serde(EnrichedOrder.class)));
        aggregate(grouped, "tumbling_1m", TimeWindows.ofSizeAndGrace(MINUTE, GRACE));
        aggregate(grouped, "hopping_10m", TimeWindows.ofSizeAndGrace(Duration.ofMinutes(10), GRACE)
                .advanceBy(MINUTE));

        // orders is keyed by city. The repartition produces the same order_id key as cancellations.
        var ordersById = enriched.selectKey((city, order) -> order.order().orderId())
                .repartition(Repartitioned.<String, EnrichedOrder>as("orders-by-id")
                        .withKeySerde(keySerde).withValueSerde(Json.serde(EnrichedOrder.class))
                        .withNumberOfPartitions(1));
        ordersById.join(cancellations.filter((id, cancel) -> cancel != null && cancel.orderId().equals(id)),
                        MatchedOrder::new, JoinWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), GRACE),
                        StreamJoined.with(keySerde, Json.serde(EnrichedOrder.class), cancelSerde)
                                .withStoreName("order-cancellation"))
                .filter((id, match) -> match.cancelledAfterPayment())
                .mapValues((id, match) -> {
                    var order = match.enriched();
                    return new CancelledOrder(id, order.city(), order.cityName(), order.order().paidAt(),
                            match.cancellation().cancelledAt(), "cancelled_after_payment");
                })
                .to(CANCELLED, Produced.with(keySerde, Json.serde(CancelledOrder.class)));
        return builder.build();
    }

    private static void aggregate(KGroupedStream<String, EnrichedOrder> grouped, String type, TimeWindows windows) {
        grouped.windowedBy(windows)
                .aggregate(() -> new Totals(0, 0, ""), (city, order, totals) -> totals.add(order),
                        Materialized.<String, Totals, WindowStore<Bytes, byte[]>>as(type + "-store")
                                .withKeySerde(Serdes.String()).withValueSerde(Json.serde(Totals.class)))
                .toStream()
                .map((key, totals) -> {
                    Instant start = key.window().startTime();
                    var view = new CityWindow(type, key.key(), totals.cityName(), start.toString(),
                            key.window().endTime().toString(), totals.count(), totals.sum(), totals.average());
                    return KeyValue.pair(CityWindow.key(type, key.key(), start), view);
                })
                .to(WINDOWS, Produced.with(Serdes.String(), Json.serde(CityWindow.class)));
    }

    static KafkaStreams open(Path state) {
        var properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        properties.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        properties.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 0);
        properties.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
        return new KafkaStreams(topology(), properties);
    }
}
