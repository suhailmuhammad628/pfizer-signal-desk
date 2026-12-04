-- signal_metrics.sql
-- Purpose: from the 2x2 counts, compute PRR, ROR with 95% CI, chi-square and the signal flag
-- Needs:   view counts, registered by the calling script
-- Casts to DOUBLE prevent integer overflow on full data (four totals multiplied together)
WITH m AS (
    SELECT *,
        (a / (a + b)) / (c / (c + d)) AS prr,
        (CAST(a AS DOUBLE) * d) / (CAST(b AS DOUBLE) * c) AS ror,
        SQRT(1.0/a + 1.0/b + 1.0/c + 1.0/d) AS se_log_ror,
        -- chi-square with Yates correction; GREATEST keeps the corrected term from going negative
        CAST(n AS DOUBLE)
          * POW(GREATEST(ABS(CAST(a AS DOUBLE) * d - CAST(b AS DOUBLE) * c) - n / 2.0, 0), 2)
          / (CAST(a + b AS DOUBLE) * (c + d) * (a + c) * (b + d)) AS chi2
    FROM counts
)
SELECT *,
    EXP(LN(ror) - 1.96 * se_log_ror) AS ror_lower,
    EXP(LN(ror) + 1.96 * se_log_ror) AS ror_upper,
    -- Evans criteria; a null PRR (c = 0) counts as not a signal
    COALESCE(a >= 3 AND prr >= 2 AND chi2 >= 4, false) AS is_signal
FROM m