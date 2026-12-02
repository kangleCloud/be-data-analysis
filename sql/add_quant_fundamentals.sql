-- 在现有量化专库执行，可重复运行，名称与日线归档不变。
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
