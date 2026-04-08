package com.pipeline.api;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.Set;

@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "*")
public class DashboardController {

    private final JdbcTemplate jdbcTemplate;
    private final StringRedisTemplate redisTemplate;

    public DashboardController(JdbcTemplate jdbcTemplate, StringRedisTemplate redisTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.redisTemplate = redisTemplate;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "ok");
    }

    @GetMapping("/prices/latest")
    public Map<String, String> latestPrices() {
        Set<String> keys = redisTemplate.keys("price:*");
        if (keys == null || keys.isEmpty()) {
            return Map.of();
        }
        var result = new java.util.HashMap<String, String>();
        for (String key : keys) {
            String value = redisTemplate.opsForValue().get(key);
            if (value != null) {
                result.put(key.replace("price:", ""), value);
            }
        }
        return result;
    }

    @GetMapping("/prices/{symbol}")
    public List<Map<String, Object>> priceHistory(
            @PathVariable String symbol,
            @RequestParam(defaultValue = "100") int limit) {
        return jdbcTemplate.queryForList(
                "SELECT symbol, price, volume, timestamp FROM crypto_prices WHERE symbol = ? ORDER BY timestamp DESC LIMIT ?",
                symbol.toUpperCase(), limit
        );
    }

    @GetMapping("/anomalies")
    public List<Map<String, Object>> recentAnomalies(
            @RequestParam(defaultValue = "50") int limit) {
        return jdbcTemplate.queryForList(
                "SELECT symbol, price, z_score, window_avg, anomaly_type, timestamp FROM anomalies ORDER BY timestamp DESC LIMIT ?",
                limit
        );
    }

    @GetMapping("/anomalies/{symbol}")
    public List<Map<String, Object>> anomaliesBySymbol(
            @PathVariable String symbol,
            @RequestParam(defaultValue = "50") int limit) {
        return jdbcTemplate.queryForList(
                "SELECT symbol, price, z_score, window_avg, anomaly_type, timestamp FROM anomalies WHERE symbol = ? ORDER BY timestamp DESC LIMIT ?",
                symbol.toUpperCase(), limit
        );
    }
}
