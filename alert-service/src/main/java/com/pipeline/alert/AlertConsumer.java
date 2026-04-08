package com.pipeline.alert;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipeline.common.AnomalyEvent;
import com.pipeline.common.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AlertConsumer {

    private static final Logger log = LoggerFactory.getLogger(AlertConsumer.class);

    private final AlertDeduplicator deduplicator;
    private final SlackNotifier slackNotifier;
    private final ObjectMapper objectMapper;

    public AlertConsumer(AlertDeduplicator deduplicator, SlackNotifier slackNotifier, ObjectMapper objectMapper) {
        this.deduplicator = deduplicator;
        this.slackNotifier = slackNotifier;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.ANOMALIES, groupId = "alert-service")
    public void onAnomaly(String message) {
        try {
            AnomalyEvent anomaly = objectMapper.readValue(message, AnomalyEvent.class);

            if (deduplicator.shouldAlert(anomaly)) {
                String alertMessage = formatAlert(anomaly);
                slackNotifier.send(alertMessage);
                log.info("Alert sent for {} {}", anomaly.symbol(), anomaly.anomalyType());
            } else {
                log.debug("Alert suppressed (dedup) for {} {}", anomaly.symbol(), anomaly.anomalyType());
            }
        } catch (Exception e) {
            log.error("Failed to process anomaly alert", e);
        }
    }

    private String formatAlert(AnomalyEvent anomaly) {
        return String.format(
                "🚨 *%s %s* | Price: $%s | Z-score: %.2f | Avg: $%s | StdDev: $%s",
                anomaly.symbol(),
                anomaly.anomalyType(),
                anomaly.price().toPlainString(),
                anomaly.zScore(),
                anomaly.windowAvg().toPlainString(),
                anomaly.windowStdDev().toPlainString()
        );
    }
}
