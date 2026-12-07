# Desafio Técnico — Engenharia de Dados | Bling

## 1. Objetivo

Este projeto tem como objetivo implementar um pipeline de engenharia de dados para processamento de eventos de utilização de uma API, utilizando uma arquitetura Medallion composta pelas camadas Bronze, Silver e Gold.

A solução contempla a ingestão de dados brutos, tratamento de inconsistências, tipagem, deduplicação, correlação de eventos, construção de indicadores analíticos e disponibilização dos resultados em um banco de dados persistente.

## 2. Stack tecnológica

| Tecnologia | Finalidade |
|---|---|
| Python 3.12 | Controle e orquestração do pipeline |
| DuckDB 2.0.1 | Motor de processamento SQL e banco analítico |
| Pandas 3.1.2 | Ingestão e transporte de dados |
| PyArrow 26.0.1 | Persistência em formato Parquet |
| Apache Parquet | Armazenamento colunar |
| Docker | Isolamento do ambiente de execução |
| Docker Compose | Gerenciamento do ambiente |
| Git e GitHub | Controle de versão |

## 3. Arquitetura da solução

O projeto utiliza uma arquitetura Medallion, separando as responsabilidades de ingestão, tratamento e disponibilização dos dados.

```text
             JSON Lines
                 |
                 v
          +-------------+
          |   BRONZE    |
          |   Parquet   |
          +-------------+
                 |
             DuckDB SQL
                 |
                 v
          +-------------+
          |   SILVER    |
          |             |
          | api_request |
          | api_response|
          +-------------+
                 |
          INNER JOIN / SQL
                 |
                 v
          +-------------+
          |    GOLD     |
          |   Parquet   |
          +-------------+
                 |
                 v
          +-------------+
          |   SERVING   |
          |   DuckDB    |
          +-------------+
                 |
                 v
            analytics.py
```

O armazenamento das camadas é realizado no filesystem local, utilizando arquivos Parquet particionados por data.

O DuckDB é utilizado em memória durante o processamento das transformações SQL. Para consumo analítico, os dados da camada Gold são materializados em um banco DuckDB persistente.

Essa arquitetura permite separar o armazenamento dos dados, o processamento das transformações e o consumo analítico.

## 4. Estrutura do projeto

```text
desafio-bling/
├── bling-teste-eng-dados/
│   └── eventos_api_10k.json
├── data_lake_storage/
│   ├── bronze/
│   │   └── events/
│   ├── silver/
│   │   ├── api_request/
│   │   └── api_response/
│   ├── gold/
│   │   └── api_daily_metrics/
│   └── serving/
│       └── analytics.duckdb
├── sql/
│   ├── silver_api_request.sql
│   ├── silver_api_response.sql
│   ├── gold_api_daily_metrics.sql
│   ├── analytics_top_resources.sql
│   └── analytics_error_rate.sql
├── data_lake.py
├── analytics.py
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── .gitignore
├── .dockerignore
└── README.md
```

O diretório `data_lake_storage` é gerado automaticamente durante a execução do pipeline.

## 5. Preparação do ambiente

### 5.1. Pré-requisitos

Para executar o projeto, é necessário possuir:

- Git;
- Docker Engine ou Docker Desktop;
- Docker Compose.

Não é necessário instalar Python ou suas dependências diretamente no sistema operacional.

O projeto foi desenvolvido inicialmente em Windows e posteriormente executado e validado em um ambiente Rocky Linux utilizando WSL e Docker.

O WSL não é um requisito obrigatório. O projeto pode ser executado em outros ambientes compatíveis com Docker.

### 5.2. Clonando o repositório

No terminal do ambiente host, execute:

```bash
git clone https://github.com/lucasabnertb/desafio-bling.git
cd desafio-bling
```

Caso o repositório seja privado, será necessário possuir autorização de acesso.

### 5.3. Verificando o ambiente Docker

```bash
docker --version
docker compose version
```

### 5.4. Construindo a imagem e executando o pipeline

```bash
docker compose up --build
```

Durante a construção da imagem, as dependências Python são instaladas automaticamente conforme o arquivo `requirements.txt`.

Ao iniciar o container, o pipeline é executado, realizando o processamento das camadas Bronze, Silver, Gold e Serving.

Por se tratar de um processamento batch, o container é encerrado após a conclusão da execução.

### 5.5. Persistência dos dados

O Docker Compose utiliza um Bind Mount para compartilhar o diretório do projeto entre o ambiente host e o container.

```yaml
volumes:
  - ./:/app
```

Dessa forma, os arquivos Parquet e o banco analítico gerados durante o processamento permanecem disponíveis no filesystem do host, independentemente do encerramento do container.

### 5.6. Execução alternativa

O pipeline também pode ser executado explicitamente:

```bash
docker compose run --rm python python data_lake.py
```

Essa modalidade permite realizar novos processamentos sem manter um container continuamente ativo.

### 5.7. Consumo analítico

Após a execução bem-sucedida do pipeline:

```bash
docker compose run --rm python python analytics.py
```

O script realiza consultas diretamente no banco DuckDB persistente, sem necessidade de executar novamente o pipeline de ingestão e transformação.

## 6. Camada Bronze

A camada Bronze é responsável pela ingestão e persistência dos eventos provenientes do arquivo `eventos_api_10k.json`.

Os dados são armazenados em formato Parquet, mantendo as estruturas aninhadas dos eventos.

Foram adicionados os seguintes metadados:

| Campo | Finalidade |
|---|---|
| partition_date | Data de referência do evento para particionamento |
| ingested_at | Timestamp de ingestão em UTC |
| source | Identificação do arquivo de origem |

O particionamento é realizado fisicamente por data, permitindo a organização dos arquivos e a otimização de consultas mediante partition pruning.

Nenhuma regra de negócio de filtragem ou deduplicação é aplicada nesta camada.

A ingestão dos 10.000 eventos foi validada mediante comparação da quantidade de registros da origem com os registros persistidos.

## 7. Camada Silver

A camada Silver é responsável pelo tratamento, padronização e tipagem dos eventos armazenados na Bronze.

Foram criadas duas tabelas:

- `silver.api_request`
- `silver.api_response`

As transformações são realizadas utilizando SQL no DuckDB, com consultas armazenadas em arquivos independentes.

Principais tratamentos:

- Extração dos campos aninhados;
- Tipagem explícita dos atributos;
- Seleção exclusiva dos eventos de produção;
- Deduplicação;
- Preservação dos campos opcionais ausentes como NULL;
- Manutenção do particionamento diário.

A deduplicação é realizada utilizando a função de janela `ROW_NUMBER()`, considerando a chave `transaction` dentro de cada tipo de evento e priorizando o evento mais recente.

## 8. Camada Gold

A camada Gold é responsável pela construção dos indicadores analíticos de utilização da API.

A tabela `gold.api_daily_metrics` possui granularidade diária, considerando as seguintes dimensões:

- Data;
- Empresa;
- Aplicativo;
- Homologação do aplicativo;
- Plano;
- Recurso;
- Método HTTP;
- Versão da API;
- Status HTTP.

As métricas disponibilizadas são:

| Métrica | Descrição |
|---|---|
| total_calls | Quantidade de chamadas correlacionadas |
| avg_duration | Duração média das chamadas em segundos |
| p95_duration | Percentil 95 da duração em segundos |

O percentil 95 é calculado utilizando a função `QUANTILE_CONT()` do DuckDB.

Os códigos HTTP são classificados por meio de uma regra SQL. Para o código 429, a descrição inclui a janela de Rate Limit: segundo, minuto ou hora.

Códigos não previstos são classificados como `Não mapeado`.

### 8.1. Estratégia de correlação

Foi utilizado INNER JOIN entre as tabelas Silver, considerando exclusivamente a chave `transaction`.

A decisão foi baseada na necessidade de construir indicadores de chamadas completas, contendo informações tanto da requisição quanto da resposta.

Eventos órfãos permanecem disponíveis na Silver para auditoria e análise.

Consequentemente, a quantidade de chamadas da Gold representa chamadas correlacionadas, e não a totalidade das requisições iniciadas.

### 8.2. Referência temporal

A data do Request foi adotada como referência temporal da chamada.

A data não participa da condição de junção, permitindo correlacionar eventos de Request e Response registrados em dias distintos.

Foram identificadas 30 chamadas com eventos correlacionados em datas diferentes.

## 9. Idempotência e reprocessamento

Considerando o volume e a natureza estática do dataset, foi adotada uma estratégia Full Refresh.

Durante o reprocessamento, os arquivos anteriormente gerados são substituídos, evitando o acúmulo de registros causado pela execução repetida do pipeline.

As duplicidades provenientes da fonte original são mantidas na Bronze e tratadas exclusivamente na Silver.

A sobrescrita atual não possui garantias transacionais. Em caso de falha durante a escrita, pode ser necessário reexecutar o pipeline a partir da fonte original.

Em um cenário produtivo, essa estratégia poderia evoluir para ingestão incremental, controle persistente de lotes, escrita transacional e reprocessamento seletivo de partições.

## 10. Qualidade e tratamento dos dados

Durante o processamento, foram identificados eventos duplicados, registros de homologação, campos opcionais ausentes e eventos órfãos.

### 10.1. Conciliação entre Bronze e Silver

| Indicador | Request | Response | Total |
|---|---:|---:|---:|
| Eventos brutos | 5.032 | 4.968 | 10.000 |
| Eventos de homologação | 249 | 243 | 492 |
| Eventos de produção | 4.783 | 4.725 | 9.508 |
| Duplicidades removidas | 20 | 27 | 47 |
| Eventos na Silver | 4.763 | 4.698 | 9.461 |

### 10.2. Campos opcionais ausentes

Antes da deduplicação dos Requests de produção, foram identificados:

| Campo | Quantidade |
|---|---:|
| app_id | 122 |
| plano | 97 |
| transaction | 0 |

Os campos opcionais ausentes foram mantidos como valores nulos, evitando a introdução de informações artificiais.

### 10.3. Correlação dos eventos

| Indicador | Quantidade |
|---|---:|
| Requests únicos | 4.763 |
| Responses únicos | 4.698 |
| Chamadas correlacionadas | 4.649 |
| Requests sem Response | 114 |
| Responses sem Request | 49 |
| Chamadas em datas diferentes | 30 |

A taxa de Requests órfãos foi de aproximadamente 2,39%.

### 10.4. Resultado da Gold

| Indicador | Quantidade |
|---|---:|
| Chamadas correlacionadas | 4.649 |
| Registros agregados | 4.244 |
| Chamadas publicadas no Serving | 4.649 |

### 10.5. Testes automatizados

Foram implementadas validações para verificar:

- Correspondência entre a quantidade de registros da origem e da Bronze;
- Unicidade das transações nas tabelas Silver;
- Ausência de transações nulas na Silver;
- Ausência de registros de homologação na Silver;
- Ausência de partições nulas;
- Correspondência entre chamadas correlacionadas na Silver e chamadas agregadas na Gold;
- Correspondência entre as quantidades da Gold e do Serving.

Os testes apresentados durante a execução em Docker foram concluídos com sucesso.

## 11. Serving e consumo analítico

Os dados da camada Gold são materializados em um banco DuckDB persistente, localizado em:

```text
data_lake_storage/serving/analytics.duckdb
```

A tabela disponibilizada para consumo é:

```sql
gold.api_daily_metrics
```

O arquivo `analytics.py` realiza consultas independentes utilizando uma conexão somente para leitura.

### 11.1. Volume de chamadas por recurso

```sql
SELECT
    resource,
    SUM(total_calls) AS total_chamadas
FROM gold.api_daily_metrics
GROUP BY resource
ORDER BY total_chamadas DESC;
```

Resultado observado:

| Recurso | Chamadas |
|---|---:|
| Produtos | 1.415 |
| Pedidos | 1.166 |
| Estoques | 731 |
| Contatos | 567 |
| Notas Fiscais Eletrônicas | 426 |
| Contas a Receber | 344 |
| Total | 4.649 |

### 11.2. Taxa de erro por aplicativo

A segunda consulta analítica calcula a taxa de erro por aplicativo, considerando respostas HTTP das categorias 4xx e 5xx.

Aplicativos não identificados são excluídos apenas desse relatório específico.

As consultas analíticas encontram-se no diretório `sql`.

## 12. Orquestração

A orquestração foi implementada diretamente em Python, considerando a execução sequencial das etapas e suas dependências.

```text
process_bronze
      |
validate_bronze
      |
process_silver
      |
validate_silver
      |
analyze_silver
      |
process_gold
      |
validate_gold
      |
process_serving
```

A implementação utiliza logging, gerenciamento de conexões e interrupção do processamento em caso de falha nas validações.

Optou-se por não utilizar Apache Airflow neste cenário devido à simplicidade do fluxo, ao baixo volume de dados e à priorização da reprodutibilidade.

As funções foram organizadas de maneira independente, permitindo uma futura integração com ferramentas de orquestração.

Em uma implementação com Airflow, cada tarefa deverá inicializar sua própria conexão DuckDB e recriar as Views necessárias para consumir os arquivos Parquet das etapas anteriores.

## 13. Perguntas para discussão

### 13.1. Como evoluir o pipeline para bilhões de eventos por dia e latência de minutos?

Em um cenário de alto volume, a ingestão evoluiria de um processamento batch baseado em arquivo para uma arquitetura de processamento distribuído e contínuo.

Utilizaria Apache Kafka como plataforma de disponibilização dos eventos e Spark Structured Streaming ou tecnologia equivalente para processamento distribuído.

A camada Bronze seria armazenada em um serviço de Object Storage, como Amazon S3, preferencialmente utilizando formatos de tabela que ofereçam garantias transacionais e controle de versões, como Delta Lake ou Apache Iceberg.

As transformações da Silver seriam executadas incrementalmente, com controle de offsets, checkpoints, deduplicação e tratamento de eventos atrasados.

A correlação entre Request e Response utilizaria processamento stateful, mantendo o estado das transações durante uma janela temporal adequada ao comportamento dos eventos.

O particionamento dos dados, a compactação de arquivos e o dimensionamento dos recursos computacionais seriam definidos conforme o volume, a distribuição dos eventos e os padrões de consumo.

Para o Serving, utilizaria um banco analítico adequado à necessidade de latência, concorrência e volume.

O Airflow seria utilizado para orquestração de processos batch, manutenção das tabelas, reprocessamentos, monitoramento de dependências e rotinas complementares ao processamento contínuo.

### 13.2. Como tratar Responses que chegam horas depois do Request?

Em uma arquitetura incremental, o processamento não deve limitar a correlação aos eventos presentes na mesma partição de data.

Adotaria a chave `transaction` como identificador de correlação e manteria um controle persistente das transações que ainda não possuem o evento correspondente.

Quando um Response atrasado fosse recebido, o processamento localizaria o Request correspondente, recuperando sua data original.

A partição da Gold impactada seria identificada pela data do Request, independentemente da data de recebimento do Response.

O resultado analítico seria atualizado mediante reprocessamento seletivo da partição afetada ou operações transacionais sobre uma tabela que mantenha a granularidade de chamada.

Para garantir a corretude de métricas não aditivas, como o percentil 95, seria necessário recalcular os grupos afetados a partir dos eventos detalhados ou utilizar estruturas estatísticas apropriadas.

Essa estratégia evitaria o reprocessamento integral do histórico.

Também seriam definidos mecanismos de watermark, retenção de estado e tratamento complementar dos eventos que ultrapassassem a janela operacional esperada.

### 13.3. Como tratar a evolução de schema dos eventos?

A camada Bronze manteria o conteúdo original dos eventos, permitindo rastreabilidade e reprocessamento independentemente das mudanças realizadas na estrutura da fonte.

Na Silver, adotaria contratos de dados e schemas explícitos, estabelecendo os tipos, campos obrigatórios e regras de compatibilidade.

A adição de novos campos opcionais seria tratada de maneira compatível com os registros históricos.

Para renomeações ou mudanças incompatíveis de tipo, utilizaria regras de normalização e versionamento das transformações, mantendo a compatibilidade entre diferentes versões dos eventos durante o período de transição.

Também implementaria testes automatizados de schema e mecanismos de monitoramento para identificar alterações inesperadas.

Em uma arquitetura produtiva baseada em Kafka, avaliaria a utilização de um Schema Registry para gerenciamento e validação dos contratos de dados.

## 14. Limitações e melhorias futuras

- Evolução da estratégia Full Refresh para ingestão incremental;
- Controle persistente dos arquivos ou lotes ingeridos;
- Escrita transacional e publicação atômica dos dados;
- Eliminação da materialização intermediária em Pandas mediante exportação SQL direta para Parquet;
- Integração com Apache Airflow;
- Evolução do armazenamento local para Object Storage;
- Ampliação dos testes automatizados de qualidade;
- Validação integral do conteúdo original dos eventos;
- Monitoramento de eventos atrasados e transações órfãs.

A arquitetura foi definida considerando o escopo e o volume do desafio, priorizando simplicidade, organização, corretude e facilidade de reprodução.