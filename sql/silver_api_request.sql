
WITH extracted AS (
    SELECT
        -- Identificação da transação.
        CAST(transaction AS VARCHAR) AS transaction,
        -- Datas do evento e do particionamento.
        CAST(date AS TIMESTAMPTZ) AS event_date,
        CAST(partition_date AS DATE) AS partition_date,
        -- Identificação da empresa.
        CAST(userIdentifier."value" AS VARCHAR) AS idEmpresa,
        -- Informações do aplicativo.
        CAST(data.aplicativo.id AS BIGINT) AS app_id,
        CAST(data.aplicativo.homologado AS BOOLEAN) AS app_homologado,
        -- Informações do plano.
        CAST(data.plano.nome AS VARCHAR) AS plano,
        -- Informações da integração.
        CAST(integration."in".resource AS VARCHAR) AS resource,
        CAST(integration."in"."action" AS VARCHAR) AS action,
        CAST(integration."in"."method" AS VARCHAR) AS method,
        CAST(integration."in".path AS VARCHAR) AS path,
        CAST(integration."in".api_version AS VARCHAR) AS api_version,
        -- Informações específicas do Request.
        CAST(data.startTime AS DOUBLE) AS startTime,
        CAST(data.usuario.id AS BIGINT) AS user_id,
        CAST(data.slimCached AS BOOLEAN) AS slim_cached,
        -- Metadados.
        environment,
        ingested_at,
        source
    FROM bronze.events
    -- Mantém somente requisições de produção.
    WHERE action = 'API - Request'
      AND environment = 'api'
),
deduplicated AS (
    SELECT
        *,
        -- Identifica registros repetidos por transação.
        ROW_NUMBER() OVER (PARTITION BY transaction ORDER BY event_date DESC, ingested_at DESC) AS rn
    FROM extracted
    WHERE transaction IS NOT NULL
)
-- Mantém apenas um Request por transação.
SELECT * EXCLUDE (rn)
FROM deduplicated
WHERE rn = 1
