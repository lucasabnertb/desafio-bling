## Qualidade e tratamento dos dados

Durante o processamento das camadas Bronze e Silver, foram identificadas anomalias relacionadas à duplicidade de eventos, presença de registros de homologação e ausência de atributos opcionais.

### Resultados do processamento

| Indicador | Quantidade |
|---|---:|
| Eventos brutos ingeridos | 10.000 |
| Eventos de homologação | 492 |
| Eventos de produção | 9.508 |
| Requests duplicados removidos | 20 |
| Responses duplicados removidos | 27 |
| Requests persistidos na Silver | 4.763 |
| Responses persistidos na Silver | 4.698 |
| Total de registros na Silver | 9.461 |

### Decisões de tratamento

- A camada Bronze preserva os eventos de origem, incluindo duplicidades e registros de homologação.
- A camada Silver considera exclusivamente eventos do ambiente de produção.
- A deduplicação utiliza a função de janela `ROW_NUMBER()`, considerando a chave `transaction` dentro de cada tipo de evento.
- Campos opcionais ausentes são mantidos como valores nulos, evitando a introdução de informações artificiais.

### Testes de qualidade

Foram implementadas validações automatizadas para verificar:

- Correspondência da quantidade de registros entre a origem e a Bronze.
- Unicidade das transações em cada tabela Silver.
- Ausência de transações nulas na Silver.
- Ausência de registros de homologação na Silver.
- Ausência de valores nulos na coluna de particionamento.

Todos os testes implementados foram executados com sucesso.