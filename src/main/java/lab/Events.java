package lab;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;

final class Events {
    private Events() {}

    record Order(String orderId, long amount, String createdAt, String paidAt) {
        long timestamp() {
            return Instant.parse(createdAt).toEpochMilli();
        }
    }

    record Cancellation(String orderId, String cancelledAt) {
        long timestamp() {
            return Instant.parse(cancelledAt).toEpochMilli();
        }
    }

    record City(String name) {}
    record EnrichedOrder(String city, String cityName, Order order) {}
    record MatchedOrder(EnrichedOrder enriched, Cancellation cancellation) {
        boolean cancelledAfterPayment() {
            String paidAt = enriched.order().paidAt();
            return paidAt != null && !Instant.parse(cancellation.cancelledAt()).isBefore(Instant.parse(paidAt));
        }
    }

    record CancelledOrder(String orderId, String city, String cityName, String paidAt,
                          String cancelledAt, String status) {}

    record Totals(long count, long sum, String cityName) {
        Totals add(EnrichedOrder record) {
            return new Totals(count + 1, Math.addExact(sum, record.order().amount()), record.cityName());
        }

        BigDecimal average() {
            return BigDecimal.valueOf(sum).divide(BigDecimal.valueOf(count), 2, RoundingMode.HALF_UP);
        }
    }

    record CityWindow(String type, String city, String cityName, String windowStart, String windowEnd,
                      long count, long sum, BigDecimal average) {
        static String key(String type, String city, Instant start) {
            return type + "|" + city + "|" + start;
        }
    }
}
