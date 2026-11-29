-- 1. ROLL-UP : indicateurs annuels

SELECT
    year,
    total_transactions,
    total_amount,
    fraud_count,
    fraud_rate_pct
FROM cube_fraud
WHERE grouping_id = 15
ORDER BY year;


-- 2. DRILL-DOWN : évolution mensuelle en 2018

SELECT
    quarter,
    month,
    total_transactions,
    fraud_count,
    fraud_rate_pct
FROM cube_fraud
WHERE grouping_id = 3
    AND year = 2018
ORDER BY month;


-- 3. SLICE : indicateurs de 2019

SELECT *
FROM cube_fraud
WHERE grouping_id = 15
    AND year = 2019;


-- 4. DICE : transactions ONLINE de 2017 et 2018

SELECT
    year,
    use_chip,
    total_transactions,
    fraud_count,
    fraud_rate_pct
FROM cube_fraud
WHERE grouping_id = 13
    AND year IN (2017, 2018)
    AND use_chip = 'ONLINE'
ORDER BY year;


-- 5. PIVOT : comparaison des fraudes par paiement

SELECT *
FROM (
    SELECT
        year,
        use_chip,
        fraud_count
    FROM cube_fraud
    WHERE grouping_id = 13
)
PIVOT (
    SUM(fraud_count)
    FOR use_chip IN ('CHIP', 'SWIPE', 'ONLINE')
)
ORDER BY year;