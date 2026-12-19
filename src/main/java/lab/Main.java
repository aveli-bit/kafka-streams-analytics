package lab;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.streams.KafkaStreams;

public final class Main {
    public static void main(String[] args) throws Exception {
        String mode = args.length == 0 ? "streams" : args[0];
        switch (mode) {
            case "init" -> Demo.initialize();
            case "demo" -> Demo.generateAndVerify();
            case "recover-check" -> Demo.verifyRecovery(Instant.parse(args[1]));
            case "local" -> localExperiment();
            case "streams" -> serve();
            default -> throw new IllegalArgumentException("Expected init, demo, streams, recover-check or local");
        }
    }

    private static void serve() throws InterruptedException {
        var exited = new CountDownLatch(1);
        try (var streams = Analytics.open(Path.of(System.getenv().getOrDefault("STATE_DIR", "/state")))) {
            streams.setStateListener((now, before) -> {
                if (now == KafkaStreams.State.ERROR) exited.countDown();
            });
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                closeAndLeave(streams);
                exited.countDown();
            }, "streams-shutdown"));
            streams.start();
            exited.await();
            if (streams.state() == KafkaStreams.State.ERROR) {
                throw new IllegalStateException("Kafka Streams terminated with an error");
            }
        }
    }

    private static void localExperiment() throws Exception {
        Demo.initialize();
        Path scratch = Path.of(System.getenv().getOrDefault("STATE_DIR", "state"));
        Files.createDirectories(scratch);
        Instant start;
        try (var streams = Analytics.open(Files.createTempDirectory(scratch, "first-"))) {
            streams.start();
            try {
                start = Demo.generateAndVerify();
            } finally {
                closeAndLeave(streams);
            }
        }
        try (var streams = Analytics.open(Files.createTempDirectory(scratch, "empty-restore-"))) {
            System.out.println("restart same_application_id=true local_state_initially_empty=true");
            streams.start();
            try {
                Demo.verifyRecovery(start);
            } finally {
                closeAndLeave(streams);
            }
        }
    }

    private static void closeAndLeave(KafkaStreams streams) {
        streams.close(new KafkaStreams.CloseOptions().timeout(Duration.ofSeconds(15)).leaveGroup(true));
    }
}
