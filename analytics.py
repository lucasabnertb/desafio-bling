import os
import duckdb

def main():
    # Define o caminho do banco analítico.
    database_path = os.path.join(
        "data_lake_storage",
        "serving",
        "analytics.duckdb"
    )
    # Abre a conexão somente para leitura.
    conn = duckdb.connect(database=database_path,read_only=True)

    queries = {
        "Top 10 recursos por volume":
            "analytics_top_resources.sql",

        "Taxa de erro por aplicativo":
            "analytics_error_rate.sql"
    }

    try:
        for description, file_name in queries.items():

            sql_path = os.path.join("sql", file_name)

            with open(sql_path,"r",encoding="utf-8") as file:
                query = file.read()

            result = conn.execute(query).fetchdf()

            print(f"\n{'=' * 70}")
            print(description)
            print("=" * 70)
            print(result.to_string(index=False))
    finally:
        conn.close()

if __name__ == "__main__":
    main()
