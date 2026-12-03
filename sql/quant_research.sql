-- Python 量化研究。由部署方在应用启动前导入独立研究库；可重复执行。
-- 已有数据库使用 sql/add_quant_comments.sql 更新注释。
CREATE TABLE IF NOT EXISTS quant_data_payload (
    content_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY COMMENT '规范化内容的 SHA-256 哈希，用于去重',
    body JSON NOT NULL COMMENT '按内容去重的量化数据 JSON 正文'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化数据内容表';

CREATE TABLE IF NOT EXISTS quant_data_series (
    series VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '数据序列类型，如日线、复权因子或交易日历',
    asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '资产类型，如股票、指数或市场',
    symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '证券代码或证券池标识，市场级日历使用空字符串',
    PRIMARY KEY (series, asset_type, symbol)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化数据序列及写入锁表';

CREATE TABLE IF NOT EXISTS quant_data_revision (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY COMMENT '数据修订编号，用于引用和重放',
    series VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '数据序列类型，如日线、复权因子或交易日历',
    asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '资产类型，如股票、指数或市场',
    symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '证券代码或证券池标识，市场级日历使用空字符串',
    trade_date DATE NOT NULL COMMENT '上海时区下的数据归属日或生效日',
    source VARCHAR(255) NOT NULL COMMENT '数据来源标识',
    source_function VARCHAR(96) NOT NULL COMMENT '来源接口函数或导入方式标识',
    captured_time DATETIME(6) NOT NULL COMMENT '实际采集或导入时间，以 UTC 保存',
    available_time DATETIME(6) NOT NULL COMMENT '证据可见时间，以 UTC 保存，新浪抓取以实际观察时间为准',
    content_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '关联量化数据内容表的内容哈希',
    INDEX ix_quant_series (series, asset_type, symbol, trade_date, available_time, id),
    INDEX ix_quant_retention (trade_date, id),
    INDEX ix_quant_payload (content_hash),
    CONSTRAINT fk_quant_data_payload FOREIGN KEY (content_hash) REFERENCES quant_data_payload(content_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化数据修订和可见时间表';

CREATE TABLE IF NOT EXISTS quant_analysis_job (
    job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY COMMENT '量化任务 UUID',
    owner_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '申请账号编号，系统任务使用 SYSTEM',
    request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '申请 UUID，同一账号内用于幂等去重',
    kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '任务类型，采集、研究、回测或 AI 解读',
    status VARCHAR(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '任务执行状态，排队、运行、成功或失败',
    request_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '规范化任务类型与参数的 SHA-256 哈希，用于检测幂等冲突',
    parameters JSON NOT NULL COMMENT '规范化的任务申请参数',
    run_input JSON NULL COMMENT '计算任务冻结的参数、证券池和信号时点等输入',
    quality VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT '结果数据质量，可用、受限或不可用',
    result JSON NULL COMMENT '任务结果摘要',
    error VARCHAR(255) NULL COMMENT '任务失败原因',
    worker_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT '当前领取者的任务租约令牌',
    lease_until DATETIME(6) NULL COMMENT '任务租约到期时间，以 UTC 保存',
    retry_count TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '行情采集已安排的自动重试次数',
    retry_not_before DATETIME(6) NULL COMMENT '行情采集下次允许领取时间，以 UTC 保存',
    started_time DATETIME(6) NULL COMMENT '任务首次领取时间，以 UTC 保存',
    finished_time DATETIME(6) NULL COMMENT '任务进入终态的时间，以 UTC 保存',
    create_time DATETIME(6) NOT NULL COMMENT '任务创建时间，以 UTC 保存',
    update_time DATETIME(6) NOT NULL COMMENT '任务最近状态更新时间，以 UTC 保存',
    UNIQUE KEY uk_quant_job_request (owner_id, request_id),
    KEY ix_quant_job_claim (status, lease_until, create_time, job_id),
    KEY ix_quant_job_owner (owner_id, create_time, job_id),
    KEY ix_quant_job_retention (finished_time, job_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化任务、执行租约及结果摘要表';

CREATE TABLE IF NOT EXISTS quant_analysis_row (
    job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '所属量化任务 UUID',
    section VARCHAR(20) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '明细分区，如覆盖、候选、因子、证据或采集进度',
    row_index INT UNSIGNED NOT NULL COMMENT '同一任务和分区内从零开始的行序号',
    body JSON NOT NULL COMMENT '结果明细或采集断点的 JSON 正文',
    security_name VARCHAR(100) NULL COMMENT '用于展示的证券简称',
    security_name_source VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT '简称来源，ARCHIVED 归档或 CURRENT 现行字典',
    strategy_key VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin
        GENERATED ALWAYS AS (CASE WHEN section = 'candidates' THEN JSON_UNQUOTE(JSON_EXTRACT(body, '$.strategy')) END) VIRTUAL
        COMMENT '候选策略筛选键',
    symbol_key VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin
        GENERATED ALWAYS AS (CASE WHEN section = 'factors' THEN JSON_UNQUOTE(JSON_EXTRACT(body, '$.symbol')) END) VIRTUAL
        COMMENT '因子证券代码筛选键',
    PRIMARY KEY (job_id, section, row_index),
    KEY ix_quant_row_strategy (job_id, section, strategy_key, row_index),
    KEY ix_quant_row_symbol (job_id, section, symbol_key, row_index),
    CONSTRAINT fk_quant_analysis_job FOREIGN KEY (job_id) REFERENCES quant_analysis_job(job_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化任务结果明细与采集断点表';

CREATE TABLE IF NOT EXISTS quant_security_name (
    asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '资产类型，如股票或指数',
    symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '证券代码，指数含市场前缀',
    security_name VARCHAR(100) NOT NULL COMMENT '现行证券简称，仅用于展示',
    observed_time DATETIME(6) NOT NULL COMMENT '简称观察时间，以 UTC 保存',
    PRIMARY KEY (asset_type, symbol)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化展示证券简称字典';

CREATE TABLE IF NOT EXISTS quant_fundamental_notice (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY COMMENT '巨潮公告修订编号',
    symbol CHAR(6) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '沪深主板证券代码',
    notice_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '巨潮公告编号',
    report_period DATE NULL COMMENT '标题可确认的报告期',
    kind VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '公告类型',
    announced_time DATETIME(6) NOT NULL COMMENT '披露时间或日期，UTC；精度另存',
    date_only BOOLEAN NOT NULL COMMENT '是否仅有披露日期',
    available_time DATETIME(6) NULL COMMENT '最早可见时间，UTC；等待交易日历时为空',
    captured_time DATETIME(6) NOT NULL COMMENT '实际采集时间，UTC',
    body JSON NOT NULL COMMENT '标准化的标题、官方链接和来源披露时间',
    refresh_pending BOOLEAN NOT NULL DEFAULT FALSE COMMENT '是否待同花顺更新财务指标',
    KEY ix_quant_notice_revision (symbol,notice_id,id),
    KEY ix_quant_notice_visible (symbol,available_time,id),
    KEY ix_quant_notice_disclosure (symbol,kind,report_period,announced_time),
    KEY ix_quant_notice_waiting (available_time,id),
    KEY ix_quant_notice_refresh (refresh_pending,symbol,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化基本面公告修订与财报更新请求';

CREATE TABLE IF NOT EXISTS quant_fundamental_scan (
    scan_date DATE NOT NULL PRIMARY KEY COMMENT '已完整查询的上海自然日',
    completed_time DATETIME(6) NOT NULL COMMENT '完整查询完成时间，UTC'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巨潮公告日增量与初始化收据';

CREATE TABLE IF NOT EXISTS quant_fundamental_symbol (
    symbol CHAR(6) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY COMMENT '沪深主板证券代码',
    initialized BOOLEAN NOT NULL DEFAULT FALSE COMMENT '完成至少一次有效的初始财报采集',
    attempted_date DATE NOT NULL COMMENT '最近采集尝试的上海自然日'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='同花顺财报逐股采集断点';
