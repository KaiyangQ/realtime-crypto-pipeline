package com.pipeline.processor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipeline.common.AnomalyEvent;
import com.pipeline.common.CryptoPrice;
import com.pipeline.common.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Consumes raw prices, maintains running stats per symbol,
 * detects anomalies, and publishes them to the anomalies topic.
 * Also caches latest prices in Redis.
 */
@Component
public class AnomalyProducer {

    private static final Logger log = LoggerFactory.getLogger(AnomalyProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    // Running stats per symbol (last 100 prices)
    private final Map<String, PriceWindow> windowMap = new ConcurrentHashMap<>();
    private static final int WINDOW_SIZE = 100;
    private static final double Z_THRESHOLD = 2.5;

    public AnomalyProducer(KafkaTemplate<String, String> kafkaTemplate,
                           StringRedisTemplate redisTemplate,
                           ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.CRYPTO_PRICES, groupId = "anomaly-detector")
    public void onPrice(String message) {
        try {
            CryptoPrice price = objectMapper.readValue(message, CryptoPrice.class);

            // Cache latest price in Redis
            redisTemplate.opsForValue().set(
                    "price:" + price.symbol(),
                    price.price().toPlainString(),
                    Duration.ofMinutes(5)
            );

            // Update running window
            PriceWindow window = windowMap.computeIfAbsent(price.symbol(), k -> new PriceWindow());
            window.addPrice(price.price().doubleValue());

            // Trim to window size
            while (window.getCount() > WINDOW_SIZE) {
                window.getPrices().remove(0);
            }

            // Anomaly detection (need at least 10 data points)
            if (window.getCount() >= 10) {
                double mean = window.getMean();
                double stdDev = window.getStdDev();

                if (stdDev > 0) {
                    double zScore = (price.price().doubleValue() - mean) / stdDev;

                    if (Math.abs(zScore) > Z_THRESHOLD) {
                        String type = zScore > 0 ? "SPIKE" : "DROP";

                        AnomalyEvent anomaly = new AnomalyEvent(
                                price.symbol(),
                                price.price(),
                                Math.round(zScore * 100.0) / 100.0,
                                BigDecimal.valueOf(mean).round(new MathContext(8)),
                                BigDecimal.valueOf(stdDev).round(new MathContext(8)),
                                type,
                                Instant.now()
                        );

                        String json = objectMapper.writeValueAsString(anomaly);
                        kafkaTemplate.send(KafkaTopics.ANOMALIES, price.symbol(), json);
                        log.warn("ANOMALY: {} {} price={} z={}", price.symbol(), type, price.price(), zScore);
                    }
                }
            }
        } catch (Exception e) {
            log.error("Error processing price", e);
        }
    }
}
