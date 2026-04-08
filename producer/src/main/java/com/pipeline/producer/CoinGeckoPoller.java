package com.pipeline.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipeline.common.CryptoPrice;
import com.pipeline.common.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

/**
 * Polls CoinGecko API every 10 seconds for crypto prices
 * and publishes them to Kafka.
 */
@Component
public class CoinGeckoPoller {

    private static final Logger log = LoggerFactory.getLogger(CoinGeckoPoller.class);
    private static final String COINGECKO_URL =
            "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana&vs_currencies=usd&include_24hr_vol=true";

    private static final Map<String, String> ID_TO_SYMBOL = Map.of(
            "bitcoin", "BTCUSDT",
            "ethereum", "ETHUSDT",
            "solana", "SOLUSDT"
    );

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final RestClient restClient = RestClient.create();

    public CoinGeckoPoller(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedRate = 10000) // every 10 seconds
    public void poll() {
        try {
            String response = restClient.get()
                    .uri(COINGECKO_URL)
                    .retrieve()
                    .body(String.class);

            JsonNode root = objectMapper.readTree(response);
            Instant now = Instant.now();

            for (var entry : ID_TO_SYMBOL.entrySet()) {
                JsonNode coinNode = root.get(entry.getKey());
                if (coinNode == null) continue;

                BigDecimal price = BigDecimal.valueOf(coinNode.get("usd").asDouble());
                BigDecimal volume = BigDecimal.valueOf(coinNode.get("usd_24h_vol").asDouble());

                CryptoPrice cryptoPrice = new CryptoPrice(entry.getValue(), price, volume, now);
                String json = objectMapper.writeValueAsString(cryptoPrice);

                kafkaTemplate.send(KafkaTopics.CRYPTO_PRICES, entry.getValue(), json);
            }

            log.info("Published prices for {} coins", ID_TO_SYMBOL.size());
        } catch (Exception e) {
            log.error("Failed to fetch prices from CoinGecko", e);
        }
    }
}
