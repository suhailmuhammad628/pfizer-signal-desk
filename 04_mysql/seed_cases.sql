-- Purpose: Seed review cases from the top 20 flagged real safety signals.
-- Input: signal table populated from Wes's data. Output: Review cases.
-- Run: ONLY after loading real signals. No synthetic safety statistics.
-- Priority thresholds are demonstration rules, not clinical criteria.

USE pfizer_safety;

INSERT INTO review_case (signal_id, reviewer_id, priority, status)
SELECT s.signal_id, NULL,
    CASE WHEN s.prr >= 5 THEN 'High'
         WHEN s.prr >= 3 THEN 'Medium'
         ELSE 'Low' END,
    'Open'
FROM (
    SELECT signal_id, prr
    FROM `signal`
    WHERE signal_flag = 1
    ORDER BY prr DESC, signal_id
    LIMIT 20
) s
WHERE NOT EXISTS (
    SELECT 1 FROM review_case r WHERE r.signal_id = s.signal_id
);

SELECT * FROM review_case ORDER BY case_id;
