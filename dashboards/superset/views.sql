-- Vues de restitution BI. Les ratios sont recalculés à partir des métriques additives.

CREATE OR REPLACE VIEW v_kpi_global AS
SELECT grouping_id, total_transactions, total_amount, avg_amount,
       labeled_transactions, fraud_count, non_fraud_count, unknown_count,
       CASE WHEN labeled_transactions > 0
            THEN fraud_count * 100.0 / labeled_transactions END AS fraud_rate_pct,
       CASE WHEN total_transactions > 0
            THEN labeled_transactions * 100.0 / total_transactions END AS label_coverage_pct,
       error_count
FROM bi_cube_fraud
WHERE grouping_id = 31;

CREATE OR REPLACE VIEW v_kpi_annual AS
SELECT year, grouping_id, total_transactions, total_amount, avg_amount,
       labeled_transactions, fraud_count, non_fraud_count, unknown_count,
       CASE WHEN labeled_transactions > 0
            THEN fraud_count * 100.0 / labeled_transactions END AS fraud_rate_pct,
       CASE WHEN total_transactions > 0
            THEN labeled_transactions * 100.0 / total_transactions END AS label_coverage_pct,
       error_count
FROM bi_cube_fraud
WHERE grouping_id = 15;

CREATE OR REPLACE VIEW v_kpi_monthly AS
SELECT make_date(year, month, 1) AS month_start, year, quarter, month,
       grouping_id, total_transactions, total_amount, avg_amount,
       labeled_transactions, fraud_count, non_fraud_count, unknown_count,
       CASE WHEN labeled_transactions > 0
            THEN fraud_count * 100.0 / labeled_transactions END AS fraud_rate_pct,
       CASE WHEN total_transactions > 0
            THEN labeled_transactions * 100.0 / total_transactions END AS label_coverage_pct,
       error_count
FROM bi_cube_fraud
WHERE grouping_id = 3;

CREATE OR REPLACE VIEW v_payment_method AS
SELECT use_chip, total_transactions, total_amount, avg_amount,
       labeled_transactions, fraud_count, non_fraud_count, unknown_count,
       CASE WHEN labeled_transactions > 0
            THEN fraud_count * 100.0 / labeled_transactions END AS fraud_rate_pct,
       CASE WHEN total_transactions > 0
            THEN labeled_transactions * 100.0 / total_transactions END AS label_coverage_pct,
       error_count
FROM bi_cube_fraud
WHERE grouping_id = 29;

CREATE OR REPLACE VIEW v_mcc AS
SELECT c.mcc, d.description, c.total_transactions, c.total_amount, c.avg_amount,
       c.labeled_transactions, c.fraud_count, c.non_fraud_count, c.unknown_count,
       CASE WHEN c.labeled_transactions > 0
            THEN c.fraud_count * 100.0 / c.labeled_transactions END AS fraud_rate_pct,
       CASE WHEN c.total_transactions > 0
            THEN c.labeled_transactions * 100.0 / c.total_transactions END AS label_coverage_pct,
       c.error_count
FROM bi_cube_fraud c
LEFT JOIN bi_dim_mcc d ON d.mcc = c.mcc
WHERE c.grouping_id = 30;

CREATE OR REPLACE VIEW v_label_coverage AS
SELECT grouping_id, total_transactions, labeled_transactions, unknown_count,
       CASE WHEN total_transactions > 0
            THEN labeled_transactions * 100.0 / total_transactions END AS label_coverage_pct
FROM bi_cube_fraud
WHERE grouping_id = 31;

CREATE OR REPLACE VIEW v_fraud_analysis AS
SELECT c.year, c.quarter, c.month, c.use_chip, c.mcc,
       make_date(c.year, c.month, 1) AS month_start,
       d.description, c.total_transactions, c.total_amount, c.avg_amount,
       c.labeled_transactions, c.fraud_count, c.non_fraud_count, c.unknown_count,
       CASE WHEN c.labeled_transactions > 0
            THEN c.fraud_count * 100.0 / c.labeled_transactions END AS fraud_rate_pct,
       CASE WHEN c.total_transactions > 0
            THEN c.labeled_transactions * 100.0 / c.total_transactions END AS label_coverage_pct,
       c.error_count
FROM bi_cube_fraud c
LEFT JOIN bi_dim_mcc d ON d.mcc = c.mcc
WHERE c.grouping_id = 0;
