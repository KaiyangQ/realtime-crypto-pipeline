package com.pipeline.processor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipeline.common.CryptoPrice;
import com.pipeline.common.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;

/**
 * Persists price data to PostgreSQL for historical queries and Grafana dashboards.
 */
@Component
public class PricePersistence {

    private static final Logger log = LoggerFactory.getLogger(PricePersistence.class);

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public PricePersistence(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaTopics.CRYPTO_PRICES, groupId = "price-persistence")
    public void onPrice(String message) {
        try {
            CryptoPrice price = objectMapper.readValue(message, CryptoPrice.class);

            jdbcTemplate.update(
                    "INSERT INTO crypto_prices (symbol, price, volume, timestamp) VALUES (?, ?, ?, ?)",
                    price.symbol(),
                    price.price(),
                    price.volume(),
                    Timestamp.from(price.timestamp())
            );
        } catch (Exception e) {
            log.error("Failed to persist price", e);
        }
    }
}
