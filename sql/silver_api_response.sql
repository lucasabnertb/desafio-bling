
WITH extracted AS (
    SELECT
        -- Identificação da transação.
        CAST(transaction AS VARCHAR) AS transaction,
        -- Datas do evento e do particionamento.
        CAST(date AS TIMESTAMPTZ) AS event_date,
        CAST(partition_date AS DATE) AS partition_date,
        -- Identificação da empresa.
        CAST(userIdentifier."value" AS VARCHAR) AS idEmpresa,
        -- Informações da integração.
        CAST(integration."in".resource AS VARCHAR) AS resource,
        CAST(integration."in"."action" AS VARCHAR) AS action,
        CAST(integration."in"."method" AS VARCHAR) AS method,
        CAST(integration."in".path AS VARCHAR) AS path,
        CAST(integration."in".api_version AS VARCHAR) AS api_version,
        -- Informações específicas do Response.
        CAST(data.httpStatusCode AS INTEGER) AS httpStatusCode,
        CAST(integration."in".duration AS DOUBLE) AS duration,
        CAST(data.endTime AS DOUBLE) AS endTime,
        -- Informações relacionadas ao Rate Limit.
        CAST(data.period AS VARCHAR) AS period,
        CAST(data."limit" AS BIGINT) AS rate_limit,
        -- Metadados.
        environment,
        ingested_at,
        source
    FROM bronze.events
    -- Mantém somente respostas de produção.
    WHERE action = 'API - Response'
      AND environment = 'api'
),
deduplicated AS (
    SELECT
        *,
        -- Identifica respostas repetidas.
        ROW_NUMBER() OVER (PARTITION BY transaction ORDER BY event_date DESC, ingested_at DESC) AS rn
    FROM extracted
    WHERE transaction IS NOT NULL
)
-- Mantém apenas um Response por transação.
SELECT * EXCLUDE (rn)
FROM deduplicated
WHERE rn = 1
