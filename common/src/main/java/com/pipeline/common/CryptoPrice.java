package com.pipeline.common;

import java.math.BigDecimal;
import java.time.Instant;

public record CryptoPrice(
        String symbol,
        BigDecimal price,
        BigDecimal volume,
        Instant timestamp
) {}
