-- gold.primes_sinistres_annee: premiums, claims and loss ratio (S/P) by product x year.
-- Migrated from 03_primes_sinistres.sas, steps 1 (PROC SQL) and 2 (DATA step with RETAIN).
--
-- The 3 inputs (premiums, policies, claims, in curly braces below) are DataFrames passed as
-- spark.sql(query, premiums=df, ...): Spark replaces each placeholder by the DataFrame.
--
-- Definitions (same as SAS):
--   primes_emises     sum of premium amounts, by year of the DUE date
--   primes_encaissees same, only PAID premiums
--   sinistres         sum of claim amounts, by year of DEATH (incurred, not notified)
--   sp                sinistres / primes_emises         (NULL when no premium)
--   sp_cumule         running claims / running premiums (NULL when no premium yet)

WITH primes AS (
    SELECT pol.product_code,
           YEAR(pre.due_date)                                                     AS annee,
           SUM(pre.amount)                                                        AS primes_emises,
           SUM(CASE WHEN pre.payment_status = 'PAID' THEN pre.amount ELSE 0 END) AS primes_encaissees
    FROM {premiums} AS pre
    INNER JOIN {policies} AS pol
            ON pre.policy_id = pol.policy_id
    GROUP BY pol.product_code, annee        -- alias reused: SAS "calculated annee"
),

sinistres AS (
    SELECT pol.product_code,
           YEAR(clm.death_date) AS annee,
           COUNT(*)             AS nb_sinistres,
           SUM(clm.claim_amount) AS sinistres
    FROM {claims} AS clm
    INNER JOIN {policies} AS pol
            ON clm.policy_id = pol.policy_id
    GROUP BY pol.product_code, annee
),

-- FULL JOIN: keep the years with premiums but no claim, AND the reverse
ps AS (
    SELECT COALESCE(p.product_code, s.product_code) AS product_code,
           COALESCE(p.annee, s.annee)               AS annee,
           COALESCE(p.primes_emises, 0)             AS primes_emises,
           COALESCE(p.primes_encaissees, 0)         AS primes_encaissees,
           COALESCE(s.nb_sinistres, 0)              AS nb_sinistres,
           COALESCE(s.sinistres, 0)                 AS sinistres
    FROM primes AS p
    FULL OUTER JOIN sinistres AS s
            ON p.product_code = s.product_code
           AND p.annee = s.annee
),

-- SAS RETAIN + FIRST.product_code = a running total that restarts for each product.
-- ROWS (not the default RANGE frame): each row adds exactly its own values.
cumuls AS (
    SELECT ps.*,
           SUM(primes_emises) OVER w AS cumul_primes,
           SUM(sinistres)     OVER w AS cumul_sinistres
    FROM ps
    WINDOW w AS (
        PARTITION BY product_code
        ORDER BY annee
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )
)

SELECT product_code,
       annee,
       primes_emises,
       primes_encaissees,
       nb_sinistres,
       sinistres,
       cumul_primes,
       cumul_sinistres,
       -- No ELSE: NULL, like the SAS missing value "."
       CASE WHEN primes_emises > 0
            THEN CAST(sinistres AS DOUBLE) / CAST(primes_emises AS DOUBLE) END AS sp,
       CASE WHEN cumul_primes > 0
            THEN CAST(cumul_sinistres AS DOUBLE) / CAST(cumul_primes AS DOUBLE) END AS sp_cumule
FROM cumuls
