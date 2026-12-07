import os
import duckdb
import pandas as pd
import logging
from datetime import datetime, timezone
import shutil

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)



class DataLake:
    
    def __init__(self, data_lake_path: str):
        # Define o diretório principal do Data Lake.
        self.data_lake_path = data_lake_path
        # Cria os diretórios físicos.
        self.ensure_directory_exists()
        # Inicializa o DuckDB em memória.
        self.conn = duckdb.connect(database=":memory:")
        # Cria os schemas lógicos.
        self.create_schemas()
        logger.info(f"Data Lake inicializado em {data_lake_path}")


    def ensure_directory_exists(self):
        # Cria os diretórios físicos das três camadas.
        for layer in ["bronze", "silver", "gold"]:
            layer_path = os.path.join(self.data_lake_path, layer)
            os.makedirs(layer_path, exist_ok=True)
            logger.info(f"Diretório {layer_path} disponível.")


    def create_schemas(self):
        # Cria os schemas lógicos dentro do DuckDB.
        for schema in ["bronze", "silver", "gold"]:
            self.conn.execute(
                f"CREATE SCHEMA IF NOT EXISTS {schema}"
            )

            logger.info(f"Schema {schema} inicializado.")


    def ingest_data(self,data:pd.DataFrame,table_name: str,layer: str = "bronze",partition_by: str = None,overwrite: bool = False) -> str:
        # Define o caminho físico da tabela no Data Lake.
        base_path = os.path.join(self.data_lake_path,layer,table_name)

        # Define o caminho de saída conforme o particionamento.
        if partition_by:
            # Valida a existência da coluna de particionamento.
            if partition_by not in data.columns:
                raise ValueError(
                    f"Coluna {partition_by} não encontrada."
                )
            file_path = base_path
        else:
            file_path = f"{base_path}.parquet"
        # Verifica se já existem dados armazenados.
        if os.path.exists(file_path):
            # Caso a sobrescrita esteja habilitada,
            # remove os dados da execução anterior.
            if overwrite:
                if os.path.isdir(file_path):
                    # Remove o diretório e suas partições.
                    shutil.rmtree(file_path)
                else:
                    # Remove o arquivo Parquet existente.
                    os.remove(file_path)
                logger.info(
                    f"Dados anteriores removidos de {file_path}"
                )
            else:
                # Impede uma carga acidental sobre dados existentes.
                raise FileExistsError(
                    f"Já existem dados em {file_path}. "
                    "Utilize overwrite=True para reprocessar."
                )
        # Garante a existência do diretório da camada.
        os.makedirs(
            os.path.dirname(file_path),
            exist_ok=True
        )
        # Persiste os dados em Parquet particionado.
        if partition_by:
            data.to_parquet(file_path, partition_cols=[partition_by],compression="zstd",index=False)
        else:
            # Persiste os dados em um arquivo Parquet único.
            data.to_parquet(file_path,compression="zstd",index=False)
        logger.info(f"{len(data)} registros persistidos em {file_path}")

        return file_path


    def create_view(self,file_path: str,table_name: str,layer: str = "bronze"):

        # Identifica se os arquivos estão particionados.
        if os.path.isdir(file_path):
            file_path = os.path.join(file_path,"**","*.parquet")
        # Normaliza o caminho para Windows e Linux.
        file_path = file_path.replace("\\", "/")
        # Protege os identificadores e o caminho no SQL.
        file_path = file_path.replace("'", "''")
        layer = layer.replace('"', '""')
        table_name = table_name.replace('"', '""')

        # Cria uma referência lógica aos arquivos Parquet.
        self.conn.execute(f"""
            CREATE OR REPLACE VIEW "{layer}"."{table_name}" AS
            SELECT *
            FROM read_parquet(
                '{file_path}',
                hive_partitioning = true
            )
        """)

        logger.info(f"View {layer}.{table_name} criada.")

    def transform_data(self,query: str,table_name: str,layer: str = "silver",partition_by: str = None,overwrite: bool = True) -> str:

      # Executa a transformação utilizando SQL no DuckDB.
      result = self.query_data(query)

      logger.info(
          f"Transformação {layer}.{table_name}: "
          f"{len(result)} registros."
      )

      # Persiste o resultado utilizando o método de
      # ingestão já existente na classe.
      file_path = self.ingest_data(data=result,table_name=table_name,layer=layer,partition_by=partition_by,overwrite=overwrite)

      # Disponibiliza os arquivos Parquet para
      # consultas SQL na camada de destino.
      self.create_view(file_path=file_path, table_name=table_name,layer=layer)

      return file_path


    def query_data(self, query: str) -> pd.DataFrame:
        # Executa uma consulta SQL.
        return self.conn.execute(query).fetchdf()


    def close(self):
        # Encerra a conexão com o DuckDB.
        self.conn.close()


def process_bronze(data_lake):  
    logger.info("Iniciando processamento da Bronze.")
    
    # Define a origem dos dados.
    json_data = os.path.join(
        "bling-teste-eng-dados",
        "eventos_api_10k.json"
    )

    # Realiza a leitura do JSON Lines.
    data = pd.read_json(json_data, lines=True, dtype=False)
    
        # Preserva o conteúdo original de cada evento.
    with open(json_data, "r", encoding="utf-8") as file:

        raw_events = [
            line.rstrip("\r\n")
            for line in file
            if line.strip()
        ]

    if len(raw_events) != len(data):
        raise ValueError(
            "Divergência na leitura dos eventos brutos."
        )

    data["raw_event"] = raw_events

    # Define o particionamento diário.
    data["partition_date"] = pd.to_datetime(data["date"]).dt.date

    # Adiciona metadados de ingestão.
    data["ingested_at"] = datetime.now(timezone.utc)
    data["source"] = os.path.basename(json_data)

    # Persiste os dados na Bronze.
    file_path = data_lake.ingest_data(data=data,table_name="events",layer="bronze",partition_by="partition_date",overwrite=True)

    # Cria a View da Bronze.
    data_lake.create_view(file_path=file_path,table_name="events",layer="bronze")

    # Valida a quantidade de registros persistidos.
    total_bronze = data_lake.conn.execute("""
        SELECT COUNT(*) FROM bronze.events
    """).fetchone()[0]

    if total_bronze != len(data):
        raise ValueError(
            f"Divergência na Bronze: "
            f"Origem={len(data)}, Destino={total_bronze}"
        )
    logger.info(f"Bronze finalizada: {total_bronze} registros.")


def validate_bronze(data_lake):

    logger.info("Validando qualidade dos dados da Bronze.")
    queries = {
        "Distribuição por ambiente": """
            SELECT
                action,
                environment,
                COUNT(*) AS total
            FROM bronze.events
            GROUP BY action, environment
            ORDER BY action, environment
        """,

        "Análise de duplicidades": """
            SELECT
                action,
                COUNT(*) AS total_registros,
                COUNT(DISTINCT transaction) AS transacoes_unicas,
                COUNT(*) - COUNT(DISTINCT transaction) AS excedentes
            FROM bronze.events
            WHERE environment = 'api'
              AND transaction IS NOT NULL
            GROUP BY action
        """,

        "Campos ausentes nos Requests": """
            SELECT
                COUNT(*) AS total_requests,
                COUNT(*) FILTER (
                    WHERE data.aplicativo.id IS NULL
                ) AS app_id_nulos,
                COUNT(*) FILTER (
                    WHERE data.plano.nome IS NULL
                ) AS plano_nulos,
                COUNT(*) FILTER (
                    WHERE transaction IS NULL
                ) AS transaction_nulos
            FROM bronze.events
            WHERE action = 'API - Request'
              AND environment = 'api'
        """
    }

    # Executa cada consulta de qualidade.
    for description, query in queries.items():

        logger.info(description)

        result = data_lake.query_data(query)

        print(result.to_string(index=False))


def process_silver(data_lake):      
    logger.info("Iniciando processamento da camada Silver.")

    # Define as tabelas que serão processadas.
    tables = ["api_request", "api_response"]

    for table_name in tables:
        # Localiza o arquivo SQL correspondente.
        sql_path = os.path.join("sql", f"silver_{table_name}.sql")
        # Realiza a leitura da consulta SQL.
        with open(sql_path, "r", encoding="utf-8") as file:
            query = file.read()

        # Executa a transformação e persiste em Parquet.
        data_lake.transform_data(query=query,table_name=table_name,layer="silver",partition_by="partition_date",overwrite=True)

        logger.info(f"Tabela silver.{table_name} processada.")

    logger.info("Processamento da Silver finalizado.")
    

def validate_silver(data_lake):

    logger.info("Validando camada Silver.")

    for table_name in ["api_request", "api_response"]:

        result = data_lake.query_data(f"""
            SELECT
                COUNT(*) AS total_registros,

                COUNT(DISTINCT transaction) AS transacoes_unicas,
                COUNT(*) FILTER (WHERE transaction IS NULL) AS transacoes_nulas,
                COUNT(*) FILTER (WHERE environment IS DISTINCT FROM 'api') AS ambientes_invalidos,
                COUNT(*) FILTER (WHERE partition_date IS NULL) AS particoes_nulas
            FROM silver.{table_name}
        """)  
        
        print(f"\nValidação: silver.{table_name}")
        print(result.to_string(index=False))

        metrics = result.iloc[0]

        # Valida unicidade das transações.
        if metrics["total_registros"] != metrics["transacoes_unicas"]:
            raise ValueError(f"Duplicidades ou transações nulas em {table_name}")

        # Valida campos obrigatórios.
        for column in [
            "transacoes_nulas",
            "ambientes_invalidos",
            "particoes_nulas"
        ]:

            if metrics[column] > 0:
                raise ValueError(
                    f"Falha de qualidade em {table_name}: {column}"
                )

        logger.info(
            f"Validação de silver.{table_name} concluída."
        )

        
def analyze_silver(data_lake):
    
    logger.info("Analisando correlação dos eventos.")

    print(data_lake.query_data(f"""
        WITH correlation AS (
        SELECT
                req.transaction AS request_transaction,
                res.transaction AS response_transaction,

                req.partition_date AS request_date,
                res.partition_date AS response_date

            FROM silver.api_request AS req

            FULL OUTER JOIN silver.api_response AS res
                ON req.transaction = res.transaction

        )

        SELECT

            COUNT(*) FILTER (
                WHERE request_transaction IS NOT NULL
                AND response_transaction IS NOT NULL
            ) AS chamadas_correlacionadas,

            COUNT(*) FILTER (
                WHERE request_transaction IS NOT NULL
                AND response_transaction IS NULL
            ) AS requests_sem_response,

            COUNT(*) FILTER (
                WHERE request_transaction IS NULL
                AND response_transaction IS NOT NULL
            ) AS responses_sem_request,

            COUNT(*) FILTER (
                WHERE request_transaction IS NOT NULL
                AND response_transaction IS NOT NULL
                AND request_date <> response_date
            ) AS chamadas_em_datas_distintas

    FROM correlation"""))
           
           
    print(data_lake.query_data(f"""
        SELECT
            httpStatusCode,
            period,
            COUNT(*) AS total
        FROM silver.api_response
        GROUP BY
            httpStatusCode,
            period
        ORDER BY
            httpStatusCode,
            period;
    """))
       

def process_gold(data_lake):

    logger.info("Iniciando processamento da camada Gold.")

    table_name = "api_daily_metrics"

    # Localiza o arquivo SQL da Gold.
    sql_path = os.path.join("sql", f"gold_{table_name}.sql")

    # Carrega a consulta SQL.
    with open(sql_path, "r", encoding="utf-8") as file:
        query = file.read()

    # Executa a transformação e persiste em Parquet.
    data_lake.transform_data(query=query, table_name=table_name,layer="gold", partition_by="partition_date",overwrite=True)

    logger.info("Processamento da Gold finalizado.")


def validate_gold(data_lake):

    logger.info("Validando camada Gold.")

    # Quantidade de chamadas correlacionadas na Silver.
    expected_calls = data_lake.conn.execute("""
        SELECT COUNT(*)
        FROM silver.api_request AS req
        INNER JOIN silver.api_response AS res
            ON req.transaction = res.transaction
    """).fetchone()[0]

    # Quantidade de chamadas representadas na Gold.
    gold_calls = data_lake.conn.execute("""
        SELECT COALESCE(SUM(total_calls), 0)
        FROM gold.api_daily_metrics
    """).fetchone()[0]

    # Valida se todas as chamadas foram agregadas.
    if expected_calls != gold_calls:

        raise ValueError(
            f"Divergência na Gold: "
            f"Esperado={expected_calls}, "
            f"Encontrado={gold_calls}"
        )

    logger.info(
        f"Gold validada: {gold_calls} chamadas."
    )


def process_serving(data_lake):

    logger.info("Iniciando publicação dos dados para Serving.")

    # Define o diretório de consumo analítico.
    serving_path = os.path.join(data_lake.data_lake_path,"serving")

    os.makedirs(serving_path, exist_ok=True)

    # Define o arquivo persistente do DuckDB.
    database_path = os.path.join(serving_path,"analytics.duckdb")

    # Localiza os arquivos Parquet da Gold.
    gold_path = os.path.join(data_lake.data_lake_path,"gold","api_daily_metrics","**","*.parquet")

    gold_path = os.path.abspath(gold_path)
    gold_path = gold_path.replace("\\", "/")
    gold_path = gold_path.replace("'", "''")

    # Inicializa um banco DuckDB persistente.
    conn = duckdb.connect(database=database_path)

    try:

        # Cria o schema Gold no banco analítico.
        conn.execute("""
            CREATE SCHEMA IF NOT EXISTS gold
        """)

        # Materializa os dados da Gold no banco.
        conn.execute(f"""
            CREATE OR REPLACE TABLE gold.api_daily_metrics AS
            SELECT *
            FROM read_parquet(
                '{gold_path}',
                hive_partitioning = true
            )
        """)

        # Valida a quantidade de chamadas publicadas.
        total_calls = conn.execute("""
            SELECT COALESCE(SUM(total_calls), 0)
            FROM gold.api_daily_metrics
        """).fetchone()[0]

        expected_calls = data_lake.conn.execute("""
            SELECT COALESCE(SUM(total_calls), 0)
            FROM gold.api_daily_metrics
        """).fetchone()[0]

        if total_calls != expected_calls:

            raise ValueError("Divergência entre Gold e Serving.")

        logger.info(f"Serving finalizado: {total_calls} chamadas.")

    finally:
        conn.close()
    return database_path


def main():

    data_lake = DataLake(
        data_lake_path="data_lake_storage"
    )

    try:

        # BRONZE
        process_bronze(data_lake)
        validate_bronze(data_lake)

        # SILVER
        process_silver(data_lake)
        validate_silver(data_lake)
        analyze_silver(data_lake)

        # GOLD
        process_gold(data_lake)
        validate_gold(data_lake)

        # SERVING
        process_serving(data_lake)

        logger.info("Pipeline finalizado com sucesso.")

    finally:

        data_lake.close()


if __name__ == "__main__":
    main()
