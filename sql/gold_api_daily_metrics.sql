WITH correlated AS (
    SELECT
        req.partition_date,
        req.transaction,
        req.idEmpresa,
        req.app_id,
        req.app_homologado,
        req.plano,
        req.resource,
        req.method,
        req.api_version,
        res.httpStatusCode,
        res.period,
        res.duration
    FROM silver.api_request AS req
    INNER JOIN silver.api_response AS res
        ON req.transaction = res.transaction
),
classified AS (
    SELECT
        *,
        CASE
            WHEN httpStatusCode = 200 THEN '200 - OK'
            WHEN httpStatusCode = 201 THEN '201 - Created'
            WHEN httpStatusCode = 204 THEN '204 - No Content'
            WHEN httpStatusCode = 400 THEN '400 - Bad Request'
            WHEN httpStatusCode = 401 THEN '401 - Unauthorized'
            WHEN httpStatusCode = 403 THEN '403 - Forbidden'
            WHEN httpStatusCode = 404 THEN '404 - Not Found'
            WHEN httpStatusCode = 429 THEN CONCAT('429 - Too Many Requests - ', COALESCE(period, 'Não informado'))
            WHEN httpStatusCode = 500 THEN '500 - Internal Server Error' 
            WHEN httpStatusCode = 502 THEN '502 - Bad Gateway' 
            WHEN httpStatusCode = 503 THEN '503 - Service Unavailable'
            ELSE 'Não mapeado'
        END AS status_code
    FROM correlated
)

SELECT
    partition_date,
    idEmpresa,
    app_id,
    app_homologado,
    plano,
    resource,
    method,
    api_version,
    status_code,
    -- Quantidade de chamadas correlacionadas.
    COUNT(*) AS total_calls,
    -- Duração média em segundos.
    AVG(duration) AS avg_duration,
    -- Percentil 95 da duração em segundos.
    QUANTILE_CONT(duration, 0.95) AS p95_duration
FROM classified
GROUP BY
    partition_date,
    idEmpresa,
    app_id,
    app_homologado,
    plano,
    resource,
    method,
    api_version,
    status_code
