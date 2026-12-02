-- 在已选中的量化专库执行，可重复运行。现有任务、数据版本和正文不变。
CREATE TABLE IF NOT EXISTS quant_security_name (
    asset_type VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '资产类型，如股票或指数',
    symbol VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '证券代码，指数含市场前缀',
    security_name VARCHAR(100) NOT NULL COMMENT '现行证券简称，仅用于展示',
    observed_time DATETIME(6) NOT NULL COMMENT '简称观察时间，以 UTC 保存',
    PRIMARY KEY (asset_type, symbol)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='量化展示证券简称字典';

SET @quant_name_ddl = IF(EXISTS (
    SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
    AND table_name = 'quant_analysis_row' AND column_name = 'security_name'
), 'DO 0', 'ALTER TABLE quant_analysis_row
    ADD COLUMN security_name VARCHAR(100) NULL COMMENT ''用于展示的证券简称''');
PREPARE quant_name_stmt FROM @quant_name_ddl;
EXECUTE quant_name_stmt;
DEALLOCATE PREPARE quant_name_stmt;

SET @quant_name_source_ddl = IF(EXISTS (
    SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
    AND table_name = 'quant_analysis_row' AND column_name = 'security_name_source'
), 'DO 0', 'ALTER TABLE quant_analysis_row
    ADD COLUMN security_name_source VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NULL
        COMMENT ''简称来源，ARCHIVED 归档或 CURRENT 现行字典''');
PREPARE quant_name_stmt FROM @quant_name_source_ddl;
EXECUTE quant_name_stmt;
DEALLOCATE PREPARE quant_name_stmt;
