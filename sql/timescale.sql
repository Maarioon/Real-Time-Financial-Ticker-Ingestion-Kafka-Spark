CREATE TABLE IF NOT EXISTS ticker_avg (
  window_start timestamptz NOT NULL,
  symbol text NOT NULL,
  moving_avg_price double precision NOT NULL,
  PRIMARY KEY (symbol, window_start)
);
SELECT create_hypertable('ticker_avg', 'window_start', if_not_exists => TRUE);
