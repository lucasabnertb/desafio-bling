# Teste Técnico — Pessoa Engenheira de Dados Sênior

## Contexto

Nossa plataforma registra cada chamada à API pública como **dois eventos de log** publicados em um tópico Kafka:

- **`API - Request`** — emitido quando a requisição chega;
- **`API - Response`** — emitido quando a requisição é concluída.

Os dois eventos de uma mesma chamada são correlacionados pelo campo **`transaction`**.

Para este teste, você recebe um *dump* desse tópico no arquivo **`eventos_api_10k.json`** (formato **JSON Lines** — um evento JSON por linha, 10.000 eventos, ~5 MB), cobrindo aproximadamente 2 dias de tráfego. Os dados são sintéticos, mas reproduzem fielmente o formato e os problemas do mundo real.

Seu desafio é construir um mini pipeline de dados em camadas (arquitetura *medallion*: **bronze → silver → gold**), orquestrado, a partir desses eventos.

**Tempo esperado: 3 a 4 horas.** Não buscamos perfeição em tudo — queremos ver como você prioriza, as decisões que toma e como as comunica.

---

## Exemplos de eventos

**API - Request:**

```json
{"action":"API - Request","data":{"aplicativo":{"homologado":true,"id":21832},"parameters":{"idProduto":"63842164593"},"plano":{"nome":"PlanoLight"},"slimCached":true,"startTime":1785034960.798172,"usuario":{"id":333010}},"date":"2026-07-26T00:02:40.798172-03:00","environment":"api","host":"api-10-1-1-25.internal","integration":{"in":{"action":"ObterProduto","api_version":"v3","method":"GET","path":"/produtos/{idProduto}","resource":"Produtos"}},"ip":"84.116.46.112","source_type":"file","status":0,"transaction":"7ec8c97c44b3a2187f28550e50ff5055","userIdentifier":{"type":1,"value":"14467848225"}}
```

**API - Response:**

```json
{"action":"API - Response","data":{"endTime":1785034960.871444,"httpStatusCode":200},"date":"2026-07-26T00:02:40.871444-03:00","environment":"api","host":"api-10-1-1-221.internal","integration":{"in":{"action":"ObterProduto","api_version":"v3","duration":0.073272096,"method":"GET","path":"/produtos/{idProduto}","resource":"Produtos"}},"ip":"84.116.46.112","source_type":"file","status":0,"transaction":"7ec8c97c44b3a2187f28550e50ff5055","userIdentifier":{"type":1,"value":"14467848225"}}
```

## Dicionário de dados

Campos comuns aos dois tipos de evento:

| Campo | Tipo | Descrição |
|---|---|---|
| `action` | string | `API - Request` ou `API - Response` |
| `date` | string (ISO 8601, offset -03:00) | Momento do evento |
| `environment` | string | `api` (produção) ou `q-api` (homologação) |
| `host` | string | Servidor que atendeu a chamada |
| `ip` | string | IP de origem do cliente |
| `transaction` | string (md5) | **Chave de correlação entre request e response** |
| `userIdentifier.value` | string numérica | Identificador da empresa (cliente) |
| `integration.in.resource` | string | Recurso da API (ex.: `Produtos`, `Pedidos`) |
| `integration.in.action` | string | Operação (ex.: `ObterProduto`) |
| `integration.in.method` | string | Verbo HTTP |
| `integration.in.path` | string | Rota da API |
| `integration.in.api_version` | string | Versão da API |

Campos específicos do **request** (dentro de `data`):

| Campo | Tipo | Descrição |
|---|---|---|
| `data.startTime` | float (epoch) | Início do processamento |
| `data.aplicativo.id` | long | Aplicativo integrado que originou a chamada (**pode estar ausente**) |
| `data.aplicativo.homologado` | boolean | Se o aplicativo é homologado |
| `data.plano.nome` | string | Plano contratado pela empresa (**pode estar ausente**) |
| `data.usuario.id` | long | Usuário (0 = chamada sem usuário identificado) |
| `data.parameters` | objeto | Parâmetros de rota da chamada |

Campos específicos do **response** (dentro de `data` / `integration.in`):

| Campo | Tipo | Descrição |
|---|---|---|
| `data.endTime` | float (epoch) | Fim do processamento |
| `data.httpStatusCode` | int | Status HTTP retornado |
| `data.period` / `data.limit` | string / int | Presentes apenas em respostas `429` (janela e limite de rate limit) |
| `integration.in.duration` | double | Duração da chamada em segundos |

> ⚠️ **Sobre a qualidade dos dados:** como todo dado do mundo real, o arquivo contém imperfeições propositais — por exemplo, eventos duplicados (entrega *at-least-once* do Kafka), requests sem response correspondente (e vice-versa), campos opcionais ausentes e eventos de ambiente de homologação misturados. **Identificar, tratar e documentar essas situações faz parte da avaliação.** Não listamos todas de propósito.

---

## O desafio

### Etapa 1 — Ingestão (camada bronze)

Ingira o arquivo `eventos_api_10k.json` e persista uma camada **bronze** em formato colunar (Parquet, Delta, Iceberg ou Hudi — sua escolha):

- Preserve o conteúdo bruto dos eventos (sem perda de informação — campos aninhados podem ser mantidos como string JSON ou struct);
- Particione fisicamente por data (e hora, se julgar útil) do evento;
- Adicione metadados de ingestão que julgar pertinentes (ex.: timestamp de ingestão).

> Em produção essa etapa lê de um tópico Kafka (Structured Streaming). Ler do arquivo é suficiente; se preferir subir um Kafka local (docker-compose) e produzir/consumir os eventos, ótimo — mas trate isso como opcional, não gaste seu tempo aqui.

### Etapa 2 — Limpeza e tipagem (camada silver)

A partir da bronze, produza **duas tabelas silver**: `api_request` e `api_response`.

- Extraia e **tipe** os campos relevantes do dicionário acima (achatar o JSON: `idEmpresa`, `app_id`, `app_homologado`, `plano`, `resource`, `action`, `method`, `api_version`, `httpStatusCode`, `duration`, `startTime`/`endTime` etc.);
- Mantenha **somente eventos de produção** (`environment = 'api'`);
- Trate eventos duplicados;
- Mantenha o particionamento por data.

### Etapa 3 — Agregação (camada gold)

Produza uma tabela **gold** de métricas diárias de uso da API, **juntando request e response pela chave `transaction`**, com:

**Dimensões:** data, `idEmpresa`, `app_id`, `app_homologado`, `plano`, `resource`, `method`, `api_version` e `status_code` (descrição amigável do HTTP status, ex.: `200 - OK`, `404 - Not Found`; para `429`, concatene a janela de rate limit, ex.: `429 - Too Many Requests - minuto`; códigos não previstos → `Não mapeado`).

**Métricas:** quantidade de chamadas, duração média e duração p95 (segundos).

Pontos que esperamos ver tratados e documentados:

- Que tipo de join você usou e por quê;
- O que acontece com requests sem response (e responses sem request) — quantifique-os;
- O request e o response de uma mesma `transaction` podem cair em **datas diferentes** (chamada atravessa a meia-noite). Qual data vale para a métrica?

### Bônus (opcional — faça apenas se sobrar tempo)

1. **Data quality:** testes automatizados de qualidade entre camadas (ex.: unicidade de `transaction` por tipo de evento, campos obrigatórios não nulos, taxa de requests órfãos abaixo de um limiar, contagem bronze vs. silver). Pode usar Great Expectations, Soda, dbt tests, ou asserts próprios — o critério é a relevância dos checks, não a ferramenta.
2. **Serving:** carregue a tabela gold em um banco de dados para consumo analítico (PostgreSQL, MySQL, DuckDB...) e inclua 1 ou 2 consultas de exemplo (ex.: taxa de erro por aplicativo, top recursos por volume).

---

## Regras e simplificações permitidas

- **Stack livre**, justifique as escolhas. Usamos Spark (Scala/PySpark) + Airflow + S3, mas aceitamos soluções equivalentes (ex.: PySpark local, DuckDB/Polars para as transformações).
- Filesystem local no lugar de S3, sem necessidade de cloud.
- Priorize as etapas 1–3 na ordem; o bônus é bônus.
- Se ficar sem tempo em algo, descreva no README como faria — decisão comunicada vale mais que código incompleto e não explicado.

## Entrega

Um repositório Git (ou zip) contendo:

1. Código do pipeline;
2. O(s) dataset(s) de saída de cada camada **ou** instruções claras para gerá-los (`README` com passo a passo de execução);
3. `README.md` com: decisões de arquitetura e modelagem, tratamento dado às anomalias encontradas (com números), e as respostas das perguntas abaixo.

## Perguntas para discussão (responda brevemente no README)

1. Esse pipeline hoje é batch. Como você o evoluiria para operar com **bilhões de eventos/dia** e latência de minutos? O que muda na ingestão, no join e no serving?
2. Um response pode chegar ao tópico **horas depois** do request (late data), caindo em outra partição/dia. Como garantir a corretude do join na gold em um cenário de processamento **incremental** (sem reprocessar o histórico inteiro)?
3. O time de backend vai adicionar e renomear campos no evento ao longo do tempo. Como você lidaria com **evolução de schema** entre as camadas?

## Critérios de avaliação

| Critério | Peso |
|---|---|
| Corretude das camadas e do join request × response | 30% |
| Qualidade e organização do código; reprodutibilidade (README, como rodar) | 30% |
| Modelagem: particionamento, tipagem, idempotência/reprocessamento | 20% |
| Identificação e tratamento das anomalias de dados, com decisões documentadas | 15% |
| Perguntas para discussão | 5% |
| Bônus (data quality e/ou serving em banco analítico) | até +15% |

Boa sorte! 🚀
