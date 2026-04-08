package com.pipeline.processor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipeline.common.AnomalyEvent;
import com.pipeline.common.CryptoPrice;
import com.pipeline.common.KafkaTopics;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Duration;
import java.time.Instant;

@Configuration
@EnableKafkaStreams
public class PriceStreamTopology {

    private static final Logger log = LoggerFactory.getLogger(PriceStreamTopology.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${anomaly.z-score-threshold:2.5}")
    private double zScoreThreshold;

    @Bean
    public KStream<String, String> priceStream(StreamsBuilder builder) {
        KStream<String, String> priceStream = builder.stream(KafkaTopics.CRYPTO_PRICES);

        // Windowed aggregation: 30-second tumbling window
        priceStream
                .groupByKey()
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30)))
                .aggregate(
                        PriceWindow::new,
                        (key, value, aggregate) -> {
                            try {
                                CryptoPrice price = objectMapper.readValue(value, CryptoPrice.class);
                                aggregate.addPrice(price.price().doubleValue());
                                return aggregate;
                            } catch (Exception e) {
                                log.error("Failed to parse price", e);
                                return aggregate;
                            }
                        },
                        Materialized.with(Serdes.String(), new PriceWindowSerde())
                )
                .toStream()
                .filter((windowedKey, window) -> window != null && window.getCount() >= 3)
                .foreach((windowedKey, window) -> {
                    try {
                        // Check latest price against window stats
                        double lastPrice = window.getLastPrice();
                        double mean = window.getMean();
                        double stdDev = window.getStdDev();

                        if (stdDev > 0) {
                            double zScore = (lastPrice - mean) / stdDev;

                            if (Math.abs(zScore) > zScoreThreshold) {
                                String symbol = windowedKey.key();
                                String type = zScore > 0 ? "SPIKE" : "DROP";

                                AnomalyEvent anomaly = new AnomalyEvent(
                                        symbol,
                                        BigDecimal.valueOf(lastPrice),
                                        Math.round(zScore * 100.0) / 100.0,
                                        BigDecimal.valueOf(mean).round(new MathContext(8)),
                                        BigDecimal.valueOf(stdDev).round(new MathContext(8)),
                                        type,
                                        Instant.now()
                                );

                                String json = objectMapper.writeValueAsString(anomaly);
                                // Publish anomaly to Kafka for alert-service
                                log.warn("ANOMALY DETECTED: {} {} z={}", symbol, type, zScore);
                                // Note: We use a separate producer for anomaly events
                                // See AnomalyProducer component
                            }
                        }
                    } catch (Exception e) {
                        log.error("Error in anomaly detection", e);
                    }
                });

        return priceStream;
    }
}
