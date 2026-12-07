SELECT
    resource,
    SUM(total_calls) AS total_chamadas
FROM analytics.api_daily_metrics
GROUP BY resource
ORDER BY total_chamadas DESC
LIMIT 10;