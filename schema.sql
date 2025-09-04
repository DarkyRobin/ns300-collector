-- Safe schema for MariaDB/MySQL (avoids reserved keyword `condition`)
-- Also ensures smdr_raw exists before defining foreign key.

CREATE TABLE IF NOT EXISTS smdr_raw (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  line TEXT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS cdr (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  ts_start DATETIME NULL,
  ts_end   DATETIME NULL,
  duration_sec INT NULL,
  direction ENUM('IN','OUT') NULL,
  ext VARCHAR(16) NULL,
  co_trunk VARCHAR(16) NULL,
  dialed_number VARCHAR(64) NULL,
  caller_id VARCHAR(64) NULL,
  ring_sec INT NULL,
  result_code VARCHAR(8) NULL, -- formerly `condition`
  account_code VARCHAR(32) NULL,
  raw_id BIGINT NULL,
  KEY idx_ts_start (ts_start),
  KEY idx_ext (ext),
  KEY idx_dialed_number (dialed_number),
  KEY idx_co_trunk (co_trunk),
  CONSTRAINT fk_cdr_raw FOREIGN KEY (raw_id) REFERENCES smdr_raw(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
