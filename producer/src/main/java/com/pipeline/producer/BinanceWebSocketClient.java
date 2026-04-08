package com.pipeline.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipeline.common.CryptoPrice;
import com.pipeline.common.KafkaTopics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
public class BinanceWebSocketClient extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(BinanceWebSocketClient.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final ScheduledExecutorService reconnectExecutor = Executors.newSingleThreadScheduledExecutor();
    private WebSocketSession session;

    @Value("${binance.symbols:btcusdt,ethusdt,solusdt}")
    private String symbols;

    public BinanceWebSocketClient(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    public void connect() {
        String streams = String.join("/", List.of(symbols.split(",")).stream()
                .map(s -> s.toLowerCase() + "@trade")
                .toList());
        String url = "wss://stream.binance.com:9443/ws/" + streams;

        try {
            var client = new StandardWebSocketClient();
            this.session = client.execute(this, url).get(10, TimeUnit.SECONDS);
            log.info("Connected to Binance WebSocket: {}", symbols);
        } catch (Exception e) {
            log.error("Failed to connect to Binance WebSocket", e);
            scheduleReconnect();
        }
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        JsonNode node = objectMapper.readTree(message.getPayload());

        String symbol = node.get("s").asText();
        BigDecimal price = new BigDecimal(node.get("p").asText());
        BigDecimal volume = new BigDecimal(node.get("q").asText());
        long tradeTime = node.get("T").asLong();

        CryptoPrice cryptoPrice = new CryptoPrice(symbol, price, volume, Instant.ofEpochMilli(tradeTime));
        String json = objectMapper.writeValueAsString(cryptoPrice);

        kafkaTemplate.send(KafkaTopics.CRYPTO_PRICES, symbol, json)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to send to Kafka: {}", symbol, ex);
                    }
                });
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        log.error("WebSocket transport error", exception);
        scheduleReconnect();
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        log.warn("WebSocket closed: {}", status);
        scheduleReconnect();
    }

    private void scheduleReconnect() {
        reconnectExecutor.schedule(this::connect, 5, TimeUnit.SECONDS);
    }

    @PreDestroy
    public void disconnect() {
        reconnectExecutor.shutdown();
        if (session != null && session.isOpen()) {
            try {
                session.close();
            } catch (Exception e) {
                log.error("Error closing WebSocket", e);
            }
        }
    }
}
