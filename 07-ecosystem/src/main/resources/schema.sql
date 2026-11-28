CREATE TABLE orders (
  id VARCHAR(72) PRIMARY KEY,
  status VARCHAR(32) NOT NULL
);

CREATE TABLE outbox (
  id VARCHAR(36) PRIMARY KEY,
  aggregate_type VARCHAR(32) NOT NULL,
  aggregate_id VARCHAR(72) NOT NULL,
  type VARCHAR(32) NOT NULL,
  payload TEXT NOT NULL
);
