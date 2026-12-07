SELECT
    app_id,
    SUM(total_calls) AS total_chamadas,
    SUM(
        CASE
            WHEN status_code LIKE '4%'
              OR status_code LIKE '5%'
            THEN total_calls
            ELSE 0
        END
    ) AS total_erros,
    ROUND(
        100.0 * SUM(
            CASE
                WHEN status_code LIKE '4%'
                  OR status_code LIKE '5%'
                THEN total_calls
                ELSE 0
            END
        ) / NULLIF(SUM(total_calls), 0),
        2
    ) AS taxa_erro_pct
FROM analytics.api_daily_metrics
WHERE app_id IS NOT NULL
GROUP BY app_id
ORDER BY taxa_erro_pct DESC, total_chamadas DESC;