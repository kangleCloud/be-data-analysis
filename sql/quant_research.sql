-- Python 量化研究。由部署方在应用启动前导入独立研究库；可重复执行。
CREATE TABLE IF NOT EXISTS quant_data_payload (
    content_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    body JSON NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS quant_data_series (
    series VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (series, asset_type, symbol)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS quant_data_revision (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    series VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    trade_date DATE NOT NULL,
    source VARCHAR(255) NOT NULL,
    source_function VARCHAR(96) NOT NULL,
    captured_time DATETIME(6) NOT NULL COMMENT 'UTC采集/导入时间',
    available_time DATETIME(6) NOT NULL COMMENT 'UTC可见时间，新浪抓取以观察时间为准',
    content_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    INDEX ix_quant_series (series, asset_type, symbol, trade_date, available_time, id),
    INDEX ix_quant_retention (trade_date, id),
    INDEX ix_quant_payload (content_hash),
    CONSTRAINT fk_quant_data_payload FOREIGN KEY (content_hash) REFERENCES quant_data_payload(content_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS quant_analysis_job (
    job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    owner_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    status VARCHAR(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    parameters JSON NOT NULL,
    run_input JSON NULL COMMENT '计算任务固定的证券池、参数和信号输入',
    quality VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NULL,
    result JSON NULL,
    error VARCHAR(255) NULL,
    worker_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL,
    lease_until DATETIME(6) NULL,
    started_time DATETIME(6) NULL,
    finished_time DATETIME(6) NULL,
    create_time DATETIME(6) NOT NULL,
    update_time DATETIME(6) NOT NULL,
    UNIQUE KEY uk_quant_job_request (owner_id, request_id),
    KEY ix_quant_job_claim (status, lease_until, create_time, job_id),
    KEY ix_quant_job_owner (owner_id, create_time, job_id),
    KEY ix_quant_job_retention (finished_time, job_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS quant_analysis_row (
    job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    section VARCHAR(20) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    row_index INT UNSIGNED NOT NULL,
    body JSON NOT NULL,
    PRIMARY KEY (job_id, section, row_index),
    CONSTRAINT fk_quant_analysis_job FOREIGN KEY (job_id) REFERENCES quant_analysis_job(job_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
