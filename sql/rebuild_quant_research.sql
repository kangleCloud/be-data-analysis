-- 从仓库根目录执行，预先明确选择量化 MySQL 专库并停止量化写入。
-- 以下操作删除此库中全部量化任务、结果、原始及历史证据。其他表不参与重建。
DROP TABLE IF EXISTS quant_analysis_row;
DROP TABLE IF EXISTS quant_analysis_job;
DROP TABLE IF EXISTS quant_data_revision;
DROP TABLE IF EXISTS quant_data_series;
DROP TABLE IF EXISTS quant_data_payload;
DROP TABLE IF EXISTS quant_security_name;
DROP TABLE IF EXISTS quant_fundamental_notice;
DROP TABLE IF EXISTS quant_fundamental_scan;
DROP TABLE IF EXISTS quant_fundamental_symbol;

SOURCE sql/quant_research.sql;
