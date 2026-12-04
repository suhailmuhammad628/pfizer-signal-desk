-- signal_counts.sql
-- Purpose: compute the 2x2 counts (a, b, c, d, n) for every drug x reaction x quarter
-- Needs:   views report_drug, report_drug_scope and report_reaction, registered by the calling script
-- Drug names: the 15 in-scope drugs use A's matched ingredient (report_drug_scope);
--             all other drugs use the generic name, or the product name when generic is missing
WITH suspect AS (                 -- 1. latest version + suspect drugs; standardize name; dedupe within a report
    SELECT DISTINCT d.safetyreportid, d.year, d.quarter,
           COALESCE(UPPER(s.ingredient), UPPER(d.generic_name), UPPER(d.product_name)) AS drug
    FROM report_drug d
    LEFT JOIN report_drug_scope s
      ON  d.safetyreportid      = s.safetyreportid
      AND d.safetyreportversion = s.safetyreportversion
      AND d.drug_seq            = s.drug_seq
    WHERE d.is_latest_version
      AND d.drug_role = 1
      AND COALESCE(s.ingredient, d.generic_name, d.product_name) IS NOT NULL
),
reactions AS (                    -- 2. reactions on the latest version; dedupe within a report
    SELECT DISTINCT safetyreportid, year, quarter, reaction_pt AS reaction
    FROM report_reaction
    WHERE is_latest_version
      AND reaction_pt IS NOT NULL -- a blank reaction term cannot form a drug-reaction pair
),
pairs AS (                        -- 3. every drug x reaction pair within each report
    SELECT s.safetyreportid, s.year, s.quarter, s.drug, x.reaction
    FROM suspect s
    JOIN reactions x ON s.safetyreportid = x.safetyreportid
),
pair_n AS (                       -- 4. a: reports with this drug and this reaction
    SELECT year, quarter, drug, reaction, COUNT(DISTINCT safetyreportid) AS a
    FROM pairs GROUP BY year, quarter, drug, reaction
),
drug_n AS (                       -- 5. a + b: reports with this drug
    SELECT year, quarter, drug, COUNT(DISTINCT safetyreportid) AS drug_total
    FROM pairs GROUP BY year, quarter, drug
),
reaction_n AS (                   -- 6. a + c: reports with this reaction
    SELECT year, quarter, reaction, COUNT(DISTINCT safetyreportid) AS reaction_total
    FROM pairs GROUP BY year, quarter, reaction
),
total AS (                        -- 7. n: all reports in the quarter
    SELECT year, quarter, COUNT(DISTINCT safetyreportid) AS n
    FROM pairs GROUP BY year, quarter
)
SELECT p.year, p.quarter, p.drug, p.reaction,
       p.a,
       dn.drug_total - p.a                           AS b,
       rn.reaction_total - p.a                       AS c,
       t.n - dn.drug_total - rn.reaction_total + p.a AS d,
       t.n
FROM pair_n p
JOIN drug_n dn     ON p.year = dn.year AND p.quarter = dn.quarter AND p.drug = dn.drug
JOIN reaction_n rn ON p.year = rn.year AND p.quarter = rn.quarter AND p.reaction = rn.reaction
JOIN total t       ON p.year = t.year  AND p.quarter = t.quarter