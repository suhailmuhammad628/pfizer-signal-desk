-- analytics_queries.sql
-- Purpose: decision queries on the gold star schema; every insight number in the report
--          comes from one of these queries
-- Needs:   tables in database pfizer_dw (run ddl_star_schema.sql first on a new cluster)
-- Run:     spark-sql -S --hiveconf hive.cli.print.header=true -f analytics_queries.sql
-- Output:  each query prints a label row, then its result

USE pfizer_dw;

-- Q1. Top 3 signals for each Pfizer drug in the latest quarter (from the delivered top-signal list)
SELECT '== Q1: top 3 signals per Pfizer drug, 2025 Q4' AS query;
SELECT t.drug, d.brand, t.`rank`, t.reaction, t.a, ROUND(t.prr, 2) AS prr, ROUND(t.ror_lower, 2) AS ror_lower
FROM parquet.`s3://isom671-faers-gold-wes/gold/top_signals/` t
JOIN dim_drug d ON t.drug = d.drug
WHERE d.is_pfizer = 1 AND t.`rank` <= 3
ORDER BY t.drug, t.`rank`;

-- Q2. Anticoagulants and GI haemorrhage over 10 years: how often flagged, typical ROR
SELECT '== Q2: anticoagulants x Gastrointestinal haemorrhage, 2016-2025' AS query;
SELECT drug,
       COUNT(*) AS quarters_with_reports,
       SUM(CASE WHEN is_signal THEN 1 ELSE 0 END) AS quarters_flagged,
       SUM(a) AS reports,
       ROUND(PERCENTILE_APPROX(ror, 0.5), 2) AS median_ror
FROM signal_quarter
WHERE reaction = 'Gastrointestinal haemorrhage'
  AND drug IN ('APIXABAN', 'RIVAROXABAN', 'DABIGATRAN', 'EDOXABAN')
GROUP BY drug
ORDER BY median_ror DESC;

-- Q3. Signals in 2025 Q4 (a >= 5) that were not flagged in 2025 Q3, per in-scope drug
SELECT '== Q3: new signals in 2025 Q4 vs 2025 Q3' AS query;
WITH q4 AS (
    SELECT drug, reaction FROM signal_quarter
    WHERE year = 2025 AND quarter = 'Q4' AND is_signal AND a >= 5
),
q3 AS (
    SELECT drug, reaction, is_signal FROM signal_quarter
    WHERE year = 2025 AND quarter = 'Q3'
)
SELECT q4.drug,
       COUNT(*) AS signals_2025q4,
       SUM(CASE WHEN q3.is_signal THEN 0 ELSE 1 END) AS new_vs_2025q3
FROM q4
JOIN dim_drug d ON q4.drug = d.drug
LEFT JOIN q3 ON q4.drug = q3.drug AND q4.reaction = q3.reaction
WHERE d.in_scope = 1
GROUP BY q4.drug
ORDER BY new_vs_2025q3 DESC;

-- Q4. Fastest-rising signals: biggest jump in reports from 2025 Q3 to 2025 Q4 (in-scope drugs)
SELECT '== Q4: fastest-rising signals, 2025 Q3 -> Q4' AS query;
WITH s AS (
    SELECT drug, reaction, year, quarter, a, is_signal,
           year * 4 + CAST(SUBSTR(quarter, 2, 1) AS INT) AS qidx   -- consecutive quarter number
    FROM signal_quarter
    WHERE drug IN (SELECT drug FROM dim_drug WHERE in_scope = 1)
),
l AS (
    SELECT *,
           LAG(a)    OVER (PARTITION BY drug, reaction ORDER BY qidx) AS prev_a,
           LAG(qidx) OVER (PARTITION BY drug, reaction ORDER BY qidx) AS prev_qidx
    FROM s
)
SELECT drug, reaction, prev_a AS a_2025q3, a AS a_2025q4, a - prev_a AS increase
FROM l
WHERE year = 2025 AND quarter = 'Q4' AND prev_qidx = qidx - 1 AND is_signal
  AND LOWER(reaction) NOT LIKE '%product%' AND reaction NOT IN ('Off label use', 'Drug ineffective')
ORDER BY increase DESC
LIMIT 10;

-- Q5. Report volume per year: all drugs, the 15 in-scope drugs, the 5 Pfizer drugs
SELECT '== Q5: reports per year' AS query;
SELECT dt.year,
       COUNT(DISTINCT f.safetyreportid) AS reports_all,
       COUNT(DISTINCT CASE WHEN d.in_scope = 1 THEN f.safetyreportid END) AS reports_15_drugs,
       COUNT(DISTINCT CASE WHEN d.is_pfizer = 1 THEN f.safetyreportid END) AS reports_pfizer
FROM fact_report_reaction f
JOIN dim_drug d  ON f.drug = d.drug
JOIN dim_date dt ON f.date_key = dt.date_key
GROUP BY dt.year
ORDER BY dt.year;

-- Q6. Seriousness per in-scope drug, 2016-2025 (one row per report x drug)
SELECT '== Q6: seriousness by drug' AS query;
WITH r AS (
    SELECT DISTINCT f.drug, f.safetyreportid, s.serious, s.most_severe
    FROM fact_report_reaction f
    JOIN dim_drug d        ON f.drug = d.drug
    JOIN dim_seriousness s ON f.seriousness_key = s.seriousness_key
    WHERE d.in_scope = 1
)
SELECT drug,
       COUNT(*) AS reports,
       ROUND(AVG(serious), 3) AS serious_share,
       ROUND(AVG(CASE WHEN most_severe = 'Death' THEN 1.0 ELSE 0.0 END), 3) AS death_share,
       ROUND(AVG(CASE WHEN most_severe = 'Hospitalization' THEN 1.0 ELSE 0.0 END), 3) AS hospitalization_share
FROM r
GROUP BY drug
ORDER BY death_share DESC;

-- Q7. Who reports each in-scope drug: consumers vs health professionals
SELECT '== Q7: reporter mix by drug' AS query;
WITH r AS (
    SELECT DISTINCT f.drug, f.safetyreportid, rp.reporter_type, rp.is_health_professional
    FROM fact_report_reaction f
    JOIN dim_drug d      ON f.drug = d.drug
    JOIN dim_reporter rp ON f.reporter_key = rp.reporter_key
    WHERE d.in_scope = 1
)
SELECT drug,
       COUNT(*) AS reports,
       ROUND(AVG(CASE WHEN reporter_type = 'Consumer' THEN 1.0 ELSE 0.0 END), 3) AS consumer_share,
       ROUND(AVG(CASE WHEN is_health_professional = 1 THEN 1.0 ELSE 0.0 END), 3) AS professional_share,
       RANK() OVER (ORDER BY AVG(CASE WHEN reporter_type = 'Consumer' THEN 1.0 ELSE 0.0 END) DESC)
           AS consumer_rank
FROM r
GROUP BY drug
ORDER BY consumer_rank;

-- Q8. Patient profile per in-scope drug (shares among reports where age or sex is known)
SELECT '== Q8: patient profile by drug' AS query;
WITH r AS (
    SELECT DISTINCT f.drug, f.safetyreportid, p.age_group, p.sex
    FROM fact_report_reaction f
    JOIN dim_drug d    ON f.drug = d.drug
    JOIN dim_patient p ON f.patient_key = p.patient_key
    WHERE d.in_scope = 1
)
SELECT drug,
       COUNT(*) AS reports,
       ROUND(AVG(CASE WHEN age_group IN ('65-74', '75+') THEN 1.0
                      WHEN age_group = 'Unknown' THEN NULL ELSE 0.0 END), 3) AS share_65_plus,
       ROUND(AVG(CASE WHEN sex = 'F' THEN 1.0 WHEN sex = 'U' THEN NULL ELSE 0.0 END), 3) AS female_share,
       ROUND(AVG(CASE WHEN age_group = 'Unknown' THEN 1.0 ELSE 0.0 END), 3) AS age_missing_share
FROM r
GROUP BY drug
ORDER BY share_65_plus DESC;

-- Q9. Data completeness per year, all reports
SELECT '== Q9: data completeness by year' AS query;
WITH r AS (
    SELECT DISTINCT f.safetyreportid, dt.year, f.patient_key, f.reporter_key
    FROM fact_report_reaction f
    JOIN dim_date dt ON f.date_key = dt.date_key
)
SELECT r.year,
       COUNT(*) AS reports,
       ROUND(AVG(CASE WHEN p.age_group = 'Unknown' THEN 1.0 ELSE 0.0 END), 3) AS age_missing,
       ROUND(AVG(CASE WHEN p.sex = 'U' THEN 1.0 ELSE 0.0 END), 3) AS sex_unknown,
       ROUND(AVG(CASE WHEN rp.reporter_type = 'Consumer' THEN 1.0 ELSE 0.0 END), 3) AS consumer_share
FROM r
JOIN dim_patient p   ON r.patient_key = p.patient_key
JOIN dim_reporter rp ON r.reporter_key = rp.reporter_key
GROUP BY r.year
ORDER BY r.year;

-- Q10. Share of drug-reaction pairs meeting the Evans screen, per year
SELECT '== Q10: share of pairs flagged as signals by year' AS query;
SELECT year,
       COUNT(*) AS pairs,
       SUM(CASE WHEN is_signal THEN 1 ELSE 0 END) AS flagged,
       ROUND(AVG(CASE WHEN is_signal THEN 1.0 ELSE 0.0 END), 3) AS flagged_share
FROM signal_quarter
GROUP BY year
ORDER BY year;