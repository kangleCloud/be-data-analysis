-- 在已选中的量化专库执行。仅增加查询生成列与索引，保留旧任务和证据。
SET @quant_strategy_index = (
    SELECT COUNT(*) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'quant_analysis_row' AND index_name = 'ix_quant_row_strategy'
);
SET @quant_strategy_ddl = IF(@quant_strategy_index = 0,
    'ALTER TABLE quant_analysis_row
        ADD COLUMN strategy_key VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin
            GENERATED ALWAYS AS (CASE WHEN section = ''candidates'' THEN JSON_UNQUOTE(JSON_EXTRACT(body, ''$.strategy'')) END) VIRTUAL
            COMMENT ''候选策略筛选键'',
        ADD KEY ix_quant_row_strategy (job_id, section, strategy_key, row_index)',
    'DO 0');
PREPARE quant_row_stmt FROM @quant_strategy_ddl;
EXECUTE quant_row_stmt;
DEALLOCATE PREPARE quant_row_stmt;

SET @quant_symbol_index = (
    SELECT COUNT(*) FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'quant_analysis_row' AND index_name = 'ix_quant_row_symbol'
);
SET @quant_symbol_ddl = IF(@quant_symbol_index = 0,
    'ALTER TABLE quant_analysis_row
        ADD COLUMN symbol_key VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin
            GENERATED ALWAYS AS (CASE WHEN section = ''factors'' THEN JSON_UNQUOTE(JSON_EXTRACT(body, ''$.symbol'')) END) VIRTUAL
            COMMENT ''因子证券代码筛选键'',
        ADD KEY ix_quant_row_symbol (job_id, section, symbol_key, row_index)',
    'DO 0');
PREPARE quant_row_stmt FROM @quant_symbol_ddl;
EXECUTE quant_row_stmt;
DEALLOCATE PREPARE quant_row_stmt;
