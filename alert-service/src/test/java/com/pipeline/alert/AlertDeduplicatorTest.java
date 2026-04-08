package com.pipeline.alert;

import com.pipeline.common.AnomalyEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class AlertDeduplicatorTest {

    private AnomalyEvent createAnomaly(String symbol, String type) {
        return new AnomalyEvent(
                symbol, BigDecimal.valueOf(50000), 3.0,
                BigDecimal.valueOf(49000), BigDecimal.valueOf(100),
                type, Instant.now()
        );
    }

    @Test
    void shouldAllowFirstAlert() {
        AlertDeduplicator dedup = new AlertDeduplicator();
        // Set cooldown via reflection or use a short cooldown
        assertTrue(dedup.shouldAlert(createAnomaly("BTCUSDT", "SPIKE")));
    }

    @Test
    void shouldBlockDuplicateAlert() {
        AlertDeduplicator dedup = new AlertDeduplicator();
        AnomalyEvent anomaly = createAnomaly("BTCUSDT", "SPIKE");

        assertTrue(dedup.shouldAlert(anomaly));
        assertFalse(dedup.shouldAlert(anomaly));
    }

    @Test
    void shouldAllowDifferentSymbols() {
        AlertDeduplicator dedup = new AlertDeduplicator();

        assertTrue(dedup.shouldAlert(createAnomaly("BTCUSDT", "SPIKE")));
        assertTrue(dedup.shouldAlert(createAnomaly("ETHUSDT", "SPIKE")));
    }

    @Test
    void shouldAllowDifferentAnomalyTypes() {
        AlertDeduplicator dedup = new AlertDeduplicator();

        assertTrue(dedup.shouldAlert(createAnomaly("BTCUSDT", "SPIKE")));
        assertTrue(dedup.shouldAlert(createAnomaly("BTCUSDT", "DROP")));
    }
}
