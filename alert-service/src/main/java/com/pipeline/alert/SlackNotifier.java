package com.pipeline.alert;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.Map;

@Component
public class SlackNotifier {

    private static final Logger log = LoggerFactory.getLogger(SlackNotifier.class);

    @Value("${alert.slack.webhook-url:}")
    private String webhookUrl;

    private final RestClient restClient = RestClient.create();

    public void send(String message) {
        if (webhookUrl == null || webhookUrl.isBlank()) {
            log.info("Slack webhook not configured. Alert: {}", message);
            return;
        }

        try {
            restClient.post()
                    .uri(webhookUrl)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("text", message))
                    .retrieve()
                    .toBodilessEntity();
            log.info("Slack alert sent");
        } catch (Exception e) {
            log.error("Failed to send Slack alert", e);
        }
    }
}
