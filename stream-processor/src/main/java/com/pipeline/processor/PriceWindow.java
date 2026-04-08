package com.pipeline.processor;

import java.util.ArrayList;
import java.util.List;

/**
 * Stateful aggregate for computing windowed price statistics.
 * Used by Kafka Streams for Z-score anomaly detection.
 */
public class PriceWindow {

    private final List<Double> prices = new ArrayList<>();

    public void addPrice(double price) {
        prices.add(price);
    }

    public int getCount() {
        return prices.size();
    }

    public double getLastPrice() {
        return prices.isEmpty() ? 0.0 : prices.get(prices.size() - 1);
    }

    public double getMean() {
        if (prices.isEmpty()) return 0.0;
        return prices.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
    }

    public double getStdDev() {
        if (prices.size() < 2) return 0.0;
        double mean = getMean();
        double variance = prices.stream()
                .mapToDouble(p -> Math.pow(p - mean, 2))
                .average()
                .orElse(0.0);
        return Math.sqrt(variance);
    }

    public List<Double> getPrices() {
        return prices;
    }
}
