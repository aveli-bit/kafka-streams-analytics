package lab;

import static lab.Analytics.*;
import static lab.Events.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class Demo {
    private static final String ONE_MINUTE = "tumbling_1m";
    private static final String TEN_MINUTES = "hopping_10m";

    private Demo() {}

    static void initialize() throws Exception {
        try (var admin = admin(); var producer = producer()) {
            var names = List.of(ORDERS, CANCELLATIONS, CITIES, WINDOWS, CANCELLED);
            var existing = admin.listTopics().names().get(15, TimeUnit.SECONDS);
            if (names.stream().anyMatch(existing::contains)) {
                throw new IllegalStateException("Start with clean Kafka volumes for a new experiment");
            }
            var topics = new ArrayList<NewTopic>();
            for (String name : names) {
                var topic = new NewTopic(name, 1, (short) 1);
                if (List.of(CITIES, WINDOWS).contains(name)) {
                    topic.configs(Map.of("cleanup.policy", "compact"));
                }
                topics.add(topic);
            }
            admin.createTopics(topics).all().get(20, TimeUnit.SECONDS);
            send(producer, CITIES, "MOW", new City("Москва"));
            send(producer, CITIES, "SPB", new City("Санкт-Петербург"));
            System.out.println("topics_created=5 dictionary_rows=2");
        }
    }

    static Instant generateAndVerify() throws Exception {
        Instant start = Instant.now().truncatedTo(ChronoUnit.HOURS);
        System.out.println("base_event_time=" + start);
        try (var admin = admin(); var producer = producer(); var views = new Views()) {
            long early = send(producer, CANCELLATIONS, "m-1",
                    new Cancellation("m-1", start.plusSeconds(150).toString()));
            send(producer, CANCELLATIONS, "missing",
                    new Cancellation("missing", start.plusSeconds(151).toString()));
            awaitOffset(admin, CANCELLATIONS, early + 1);
            System.out.println("before_order cancellation_consumed id=m-1 input_offset=" + early);

            order(producer, start, "MOW", "m-1", 10_000, 20, 40);
            order(producer, start, "MOW", "m-2", 20_000, 45, 52);
            order(producer, start, "SPB", "s-1", 9_000, 65, 75);
            long lastInitial = order(producer, start, "MOW", "m-3", 5_000, 130, 140);
            awaitOffset(admin, ORDERS, lastInitial + 1);

            long normal = send(producer, CANCELLATIONS, "m-2",
                    new Cancellation("m-2", start.plusSeconds(170).toString()));
            awaitOffset(admin, CANCELLATIONS, normal + 1);
            views.await("both joins", () -> views.cancelled.containsKey("m-1") && views.cancelled.containsKey("m-2"));
            require("Москва".equals(views.cancelled.get("m-1").cityName()), "Dictionary lookup failed");
            views.cancelled.forEach((key, value) ->
                    System.out.printf("join key=%s value=%s%n", key, json(value)));
            require(views.cancelled.size() == 2, "Unmatched cancellation produced a join");
            System.out.println("join unmatched=missing output_rows=0");

            // This order arrives after the event at +130 s, before its minute closes at +180 s.
            long allowed = order(producer, start, "MOW", "late-ok", 3_000, 50, null);
            awaitOffset(admin, ORDERS, allowed + 1);
            views.catchUp();
            var moscowMinute = views.expect(ONE_MINUTE, "MOW", start, 3, 33_000, "Москва");
            var petersburgMinute = views.expect(ONE_MINUTE, "SPB", start.plusSeconds(60), 1, 9_000, "Санкт-Петербург");
            var moscowTen = views.expect(TEN_MINUTES, "MOW", start.minusSeconds(420), 4, 38_000, "Москва");
            var petersburgTen = views.expect(TEN_MINUTES, "SPB", start.minusSeconds(420), 1, 9_000, "Санкт-Петербург");
            System.out.println("late_allowed id=late-ok event_time=" + start.plusSeconds(50)
                    + " order_stream_time=" + start.plusSeconds(130));
            for (var window : List.of(moscowMinute, petersburgMinute, moscowTen, petersburgTen)) {
                System.out.printf("view topic=%s key=%s value=%s%n", WINDOWS,
                        CityWindow.key(window.type(), window.city(), Instant.parse(window.windowStart())), json(window));
            }

            long clock = order(producer, start, "MOW", "advance", 100, 900, null);
            awaitOffset(admin, ORDERS, clock + 1);
            views.catchUp();
            int before = views.windowUpdates;
            long rejected = order(producer, start, "MOW", "late-drop", 999_999, 55, null);
            awaitOffset(admin, ORDERS, rejected + 1);
            views.catchUp();
            require(before == views.windowUpdates, "Expired input changed the materialized view");
            views.expect(ONE_MINUTE, "MOW", start, 3, 33_000, "Москва");
            views.expect(TEN_MINUTES, "MOW", start.minusSeconds(420), 4, 38_000, "Москва");
            System.out.printf("late_rejected id=late-drop event_time=%s order_stream_time=%s latest_window_close=%s input_offset=%d view_updates=%d%n",
                    start.plusSeconds(55), start.plusSeconds(900), start.plusSeconds(720), rejected,
                    views.windowUpdates - before);
            System.out.println("window_and_join_checks=passed");
            return start;
        }
    }

    static void verifyRecovery(Instant start) throws Exception {
        try (var producer = producer(); var admin = admin(); var views = new Views()) {
            long offset = order(producer, start, "MOW", "after-recovery", 200, 910, null);
            awaitOffset(admin, ORDERS, offset + 1);
            views.catchUp();
            var restored = views.expect(ONE_MINUTE, "MOW", start.plusSeconds(900), 2, 300, "Москва");
            System.out.println("restored_after_empty_state " + json(restored));
            System.out.println("recovery_check=passed");
        }
    }

    private static long order(KafkaProducer<String, byte[]> producer, Instant start, String city,
                              String id, long amount, int created, Integer paid) throws Exception {
        String paidAt = paid == null ? null : start.plusSeconds(paid).toString();
        return send(producer, ORDERS, city, new Order(id, amount, start.plusSeconds(created).toString(), paidAt));
    }

    private static long send(KafkaProducer<String, byte[]> producer, String topic, String key, Object value) throws Exception {
        return producer.send(new ProducerRecord<>(topic, key, Json.bytes(value))).get(15, TimeUnit.SECONDS).offset();
    }

    private static void awaitOffset(Admin admin, String topic, long next) throws Exception {
        var partition = new TopicPartition(topic, 0);
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                var result = admin.listConsumerGroupOffsets(APP_ID).partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS);
                var offset = result.get(partition);
                if (offset != null && offset.offset() >= next) return;
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof GroupIdNotFoundException)) throw e;
            }
            Thread.sleep(150);
        }
        throw new IllegalStateException("Committed offset did not reach " + topic + ":" + next);
    }

    private static Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", BOOTSTRAP));
    }

    private static KafkaProducer<String, byte[]> producer() {
        return new KafkaProducer<>(Map.of("bootstrap.servers", BOOTSTRAP, "acks", "all",
                "key.serializer", StringSerializer.class.getName(), "value.serializer", ByteArraySerializer.class.getName()));
    }

    private static String json(Object value) {
        return new String(Json.bytes(value), StandardCharsets.UTF_8);
    }

    private static void require(boolean valid, String message) {
        if (!valid) throw new IllegalStateException(message);
    }

    private static final class Views implements AutoCloseable {
        private final KafkaConsumer<String, byte[]> reader = new KafkaConsumer<>(Map.of(
                "bootstrap.servers", BOOTSTRAP, "isolation.level", "read_committed", "enable.auto.commit", false,
                "key.deserializer", StringDeserializer.class.getName(), "value.deserializer", ByteArrayDeserializer.class.getName()));
        private final List<TopicPartition> partitions =
                List.of(new TopicPartition(WINDOWS, 0), new TopicPartition(CANCELLED, 0));
        private final Map<String, CityWindow> windows = new HashMap<>();
        private final Map<String, CancelledOrder> cancelled = new java.util.TreeMap<>();
        private int windowUpdates;

        Views() {
            reader.assign(partitions);
            reader.seekToBeginning(partitions);
        }

        void catchUp() {
            var end = reader.endOffsets(partitions);
            await("read committed results",
                    () -> partitions.stream().allMatch(partition -> reader.position(partition) >= end.get(partition)));
        }

        void await(String stage, BooleanSupplier done) {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (!done.getAsBoolean() && System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(200))) {
                    if (record.topic().equals(WINDOWS)) {
                        windows.put(record.key(), Json.read(record.value(), CityWindow.class));
                        windowUpdates++;
                    } else {
                        cancelled.put(record.key(), Json.read(record.value(), CancelledOrder.class));
                    }
                }
            }
            require(done.getAsBoolean(), "Timed out: " + stage);
        }

        CityWindow expect(String type, String city, Instant start, long count, long sum, String name) {
            var row = windows.get(CityWindow.key(type, city, start));
            require(row != null && row.count() == count && row.sum() == sum && name.equals(row.cityName()),
                    "Unexpected window at " + CityWindow.key(type, city, start) + ": " + row);
            return row;
        }

        @Override public void close() {
            reader.close(Duration.ofSeconds(5));
        }
    }
}
