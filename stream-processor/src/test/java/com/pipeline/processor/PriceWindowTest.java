package com.pipeline.processor;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PriceWindowTest {

    @Test
    void shouldComputeMean() {
        PriceWindow window = new PriceWindow();
        window.addPrice(100.0);
        window.addPrice(200.0);
        window.addPrice(300.0);

        assertEquals(200.0, window.getMean(), 0.01);
    }

    @Test
    void shouldComputeStdDev() {
        PriceWindow window = new PriceWindow();
        window.addPrice(10.0);
        window.addPrice(10.0);
        window.addPrice(10.0);

        assertEquals(0.0, window.getStdDev(), 0.01);
    }

    @Test
    void shouldReturnZeroStdDevForSinglePrice() {
        PriceWindow window = new PriceWindow();
        window.addPrice(42.0);

        assertEquals(0.0, window.getStdDev());
    }

    @Test
    void shouldTrackLastPrice() {
        PriceWindow window = new PriceWindow();
        window.addPrice(1.0);
        window.addPrice(2.0);
        window.addPrice(3.0);

        assertEquals(3.0, window.getLastPrice());
    }

    @Test
    void shouldDetectAnomalyWithHighZScore() {
        PriceWindow window = new PriceWindow();
        // Normal prices around 100
        for (int i = 0; i < 20; i++) {
            window.addPrice(100.0 + (i % 3 - 1) * 0.5);  // 99.5, 100.0, 100.5
        }

        double mean = window.getMean();
        double stdDev = window.getStdDev();

        // Anomalous price: 110 (way above normal)
        double anomalousPrice = 110.0;
        double zScore = (anomalousPrice - mean) / stdDev;

        assertTrue(Math.abs(zScore) > 2.5, "Z-score should exceed threshold for anomalous price");
    }
}
