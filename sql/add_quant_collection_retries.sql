-- 在已选中的量化专库执行。仅增加行情采集重试字段。
SET @quant_retry_columns = (
    SELECT GROUP_CONCAT(definition ORDER BY position SEPARATOR ', ')
    FROM (
        SELECT 1 AS position, 'retry_count' AS column_name,
            'ADD COLUMN retry_count TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT ''行情采集已安排的自动重试次数''' AS definition
        UNION ALL
        SELECT 2, 'retry_not_before',
            'ADD COLUMN retry_not_before DATETIME(6) NULL COMMENT ''行情采集下次允许领取时间，以 UTC 保存'''
    ) AS additions
    WHERE NOT EXISTS (
        SELECT 1 FROM information_schema.columns AS existing
        WHERE existing.table_schema = DATABASE() AND existing.table_name = 'quant_analysis_job'
            AND existing.column_name = additions.column_name
    )
);
SET @quant_retry_ddl = IF(@quant_retry_columns IS NULL, 'DO 0',
    CONCAT('ALTER TABLE quant_analysis_job ', @quant_retry_columns));
PREPARE quant_retry_stmt FROM @quant_retry_ddl;
EXECUTE quant_retry_stmt;
DEALLOCATE PREPARE quant_retry_stmt;
