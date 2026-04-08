CREATE TABLE IF NOT EXISTS crypto_prices (
    id BIGSERIAL PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    price DECIMAL(18, 8) NOT NULL,
    volume DECIMAL(30, 2),
    timestamp TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS anomalies (
    id BIGSERIAL PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    price DECIMAL(18, 8) NOT NULL,
    z_score DECIMAL(10, 4) NOT NULL,
    window_avg DECIMAL(18, 8) NOT NULL,
    window_stddev DECIMAL(18, 8) NOT NULL,
    anomaly_type VARCHAR(20) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    message TEXT NOT NULL,
    channel VARCHAR(20) NOT NULL,
    sent_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_prices_symbol_ts ON crypto_prices (symbol, timestamp DESC);
CREATE INDEX idx_anomalies_symbol_ts ON anomalies (symbol, timestamp DESC);
