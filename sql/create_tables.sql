-- active_users (1-minute windows)
CREATE TABLE IF NOT EXISTS active_users (
  window_start TIMESTAMP,
  window_end   TIMESTAMP,
  active_users INTEGER
);

-- top_products (windowed product view counts)
CREATE TABLE IF NOT EXISTS top_products (
  window_start TIMESTAMP,
  window_end   TIMESTAMP,
  product_id   TEXT,
  views        INTEGER
);

-- conversion_rates (windowed counts per event_type + derived conversion_rate)
CREATE TABLE IF NOT EXISTS conversion_rates (
  window_start   TIMESTAMP,
  window_end     TIMESTAMP,
  conversion_rate DOUBLE PRECISION,
  page_view      INTEGER DEFAULT 0,
  add_to_cart    INTEGER DEFAULT 0,
  purchase       INTEGER DEFAULT 0,
  search         INTEGER DEFAULT 0
);
d