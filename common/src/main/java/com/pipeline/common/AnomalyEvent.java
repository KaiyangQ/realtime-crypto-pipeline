package com.pipeline.common;

import java.math.BigDecimal;
import java.time.Instant;

public record AnomalyEvent(
        String symbol,
        BigDecimal price,
        double zScore,
        BigDecimal windowAvg,
        BigDecimal windowStdDev,
        String anomalyType,
        Instant timestamp
) {}
