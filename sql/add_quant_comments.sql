-- 在已选中的量化 MySQL 专库执行，给现有表和字段补齐中文注释。
-- 保留表数据、字段定义和约束，可重复执行。

ALTER TABLE quant_data_payload
    MODIFY COLUMN content_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '规范化内容的 SHA-256 哈希，用于去重',
    MODIFY COLUMN body JSON NOT NULL COMMENT '按内容去重的量化数据 JSON 正文',
    COMMENT = '量化数据内容表';

ALTER TABLE quant_data_series
    MODIFY COLUMN series VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '数据序列类型，如日线、复权因子或交易日历',
    MODIFY COLUMN asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '资产类型，如股票、指数或市场',
    MODIFY COLUMN symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '证券代码或证券池标识，市场级日历使用空字符串',
    COMMENT = '量化数据序列及写入锁表';

ALTER TABLE quant_data_revision
    MODIFY COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '数据修订编号，用于引用和重放',
    MODIFY COLUMN series VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '数据序列类型，如日线、复权因子或交易日历',
    MODIFY COLUMN asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '资产类型，如股票、指数或市场',
    MODIFY COLUMN symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '证券代码或证券池标识，市场级日历使用空字符串',
    MODIFY COLUMN trade_date DATE NOT NULL COMMENT '上海时区下的数据归属日或生效日',
    MODIFY COLUMN source VARCHAR(255) NOT NULL COMMENT '数据来源标识',
    MODIFY COLUMN source_function VARCHAR(96) NOT NULL COMMENT '来源接口函数或导入方式标识',
    MODIFY COLUMN captured_time DATETIME(6) NOT NULL COMMENT '实际采集或导入时间，以 UTC 保存',
    MODIFY COLUMN available_time DATETIME(6) NOT NULL COMMENT '证据可见时间，以 UTC 保存，新浪抓取以实际观察时间为准',
    MODIFY COLUMN content_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '关联量化数据内容表的内容哈希',
    COMMENT = '量化数据修订和可见时间表';

ALTER TABLE quant_analysis_job
    MODIFY COLUMN job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '量化任务 UUID',
    MODIFY COLUMN owner_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '申请账号编号，系统任务使用 SYSTEM',
    MODIFY COLUMN request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '申请 UUID，同一账号内用于幂等去重',
    MODIFY COLUMN kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '任务类型，采集、研究、回测或 AI 解读',
    MODIFY COLUMN status VARCHAR(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '任务执行状态，排队、运行、成功或失败',
    MODIFY COLUMN request_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '规范化任务类型与参数的 SHA-256 哈希，用于检测幂等冲突',
    MODIFY COLUMN parameters JSON NOT NULL COMMENT '规范化的任务申请参数',
    MODIFY COLUMN run_input JSON NULL COMMENT '计算任务冻结的参数、证券池和信号时点等输入',
    MODIFY COLUMN quality VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT '结果数据质量，可用、受限或不可用',
    MODIFY COLUMN result JSON NULL COMMENT '任务结果摘要',
    MODIFY COLUMN error VARCHAR(255) NULL COMMENT '任务失败原因',
    MODIFY COLUMN worker_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT '当前领取者的任务租约令牌',
    MODIFY COLUMN lease_until DATETIME(6) NULL COMMENT '任务租约到期时间，以 UTC 保存',
    MODIFY COLUMN started_time DATETIME(6) NULL COMMENT '任务首次领取时间，以 UTC 保存',
    MODIFY COLUMN finished_time DATETIME(6) NULL COMMENT '任务进入终态的时间，以 UTC 保存',
    MODIFY COLUMN create_time DATETIME(6) NOT NULL COMMENT '任务创建时间，以 UTC 保存',
    MODIFY COLUMN update_time DATETIME(6) NOT NULL COMMENT '任务最近状态更新时间，以 UTC 保存',
    COMMENT = '量化任务、执行租约及结果摘要表';

ALTER TABLE quant_analysis_row
    MODIFY COLUMN job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '所属量化任务 UUID',
    MODIFY COLUMN section VARCHAR(20) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '明细分区，如覆盖、候选、因子、证据或采集进度',
    MODIFY COLUMN row_index INT UNSIGNED NOT NULL COMMENT '同一任务和分区内从零开始的行序号',
    MODIFY COLUMN body JSON NOT NULL COMMENT '结果明细或采集断点的 JSON 正文',
    COMMENT = '量化任务结果明细与采集断点表';
