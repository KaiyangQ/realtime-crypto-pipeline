package com.pipeline.alert;

import com.pipeline.common.AnomalyEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Prevents alert fatigue by deduplicating alerts.
 * Same symbol + same anomaly type will not alert again within the cooldown window.
 */
@Component
public class AlertDeduplicator {

    @Value("${alert.cooldown-seconds:300}")
    private long cooldownSeconds = 300;

    private final Map<String, Instant> lastAlertTime = new ConcurrentHashMap<>();

    public boolean shouldAlert(AnomalyEvent anomaly) {
        String key = anomaly.symbol() + ":" + anomaly.anomalyType();
        Instant now = Instant.now();
        Instant lastAlert = lastAlertTime.get(key);

        if (lastAlert == null || now.minusSeconds(cooldownSeconds).isAfter(lastAlert)) {
            lastAlertTime.put(key, now);
            return true;
        }
        return false;
    }
}
