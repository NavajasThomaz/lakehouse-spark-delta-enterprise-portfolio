# <div align="center">Arquitetura detalhada — Lakehouse (Bronze/Silver/Gold) com Spark + Delta</div>

<div align="center">
    <img align="center" width=900 src="../src/static/images/lakehouse_banner_1700x150.png" />
    <h4>Portfólio enterprise-style de Data Engineering com Spark 3.5 + Delta Lake 3.2</h4>
</div>

<div align="center">
    <img src="https://img.shields.io/badge/python-3.11-blue.svg?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.11">
    <img src="https://img.shields.io/badge/Spark-3.5.x-orange.svg?style=for-the-badge&logo=apachespark&logoColor=white" alt="Spark 3.5.x">
    <img src="https://img.shields.io/badge/Delta%20Lake-3.2.x-0ea5e9.svg?style=for-the-badge&logo=datalake&logoColor=white" alt="Delta Lake 3.2.x">
</div>

---

## Visão geral
- Arquitetura Medallion em ambiente local (Spark + Delta) com ingestão multi-fonte, CDC simulado e checagens de qualidade fail-fast.
- Objetivo: manter dados brutos na Bronze, conformar/normalizar na Silver e publicar camadas de consumo (BI/ML) na Gold.

## Camadas e responsabilidades
- **Landing**: arquivos brutos particionados por `dt=YYYY-MM-DD`; sem garantias de schema/qualidade.
- **Bronze (Delta)**: append incremental, preserva metadados (`ingestion_file`, `ingestion_ts`, `ingest_date`), aceita schema evolution mínimo.
- **Silver (Delta)**: tipagem/normalização, dedupe, enriquecimento FX (`amount_usd`), CDC via MERGE (`latest wins`), checagens de qualidade.
- **Gold (Delta)**: consumo para BI (dims, fatos diários, funil) e ML (features 30d), com overwrite por partição lógica.

## Particionamento
- Bronze: `ingest_date`.
- Silver: `transactions` e `events` derivam `event_date` de `event_ts`; `customers` sem particionamento.
- Gold: fatos por `date` (overwrite por partição usando `replaceWhere`); features por `feature_date`.

## CDC e idempotência
- CDC simulado em `transactions_raw` usando `updated_at`; Silver aplica MERGE por `transaction_id` + `updated_at` (latest wins).
- Execuções repetíveis por data: Bronze controlada por parâmetro `--date`; Silver e Gold mantêm consistência por chave/partição, permitindo reprocessar o mesmo dia sem duplicar.

## Qualidade e observabilidade
- Checks fail-fast na Silver: rowcount > 0, PK única, not null em colunas críticas.
- Logs estruturados em JSON (ex.: `logs/silver_transform.jsonl`) registram métricas e resultados dos checks.

## FX e dados de referência
- API pública de câmbio (FX) para calcular `amount_usd`, com fallback local `data/reference/fx_rates_mock.json`.
- Enriquecimento opcional via Postgres (Docker) para dimensões.

## Layout de dados
- Landing: `data/landing/files/<fonte>/dt=YYYY-MM-DD/*`.
- Lakehouse Delta:
  - `data/lakehouse/bronze/<tabela_delta>`
  - `data/lakehouse/silver/<tabela_delta>`
  - `data/lakehouse/gold/<tabela_delta>`

## Tabelas Gold (BI e ML)
- BI: `gold.dim_customer`, `gold.fct_transactions_daily`, `gold.fct_funnel_daily`.
- ML: `gold.features_customer_30d`.

## Configuração Spark/Delta (essencial)
- `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
- `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`

## Execução e reprocessamento
- Pipeline principal: `./scripts/run_pipeline.sh <data>` (ex.: `2026-01-01`) com `PYTHONPATH=src`.
- Idempotência garantida por MERGE na Silver e overwrite por partição na Gold.

## Evidências e resultados
- Prints e contagens estão referenciados no README: seções de execução end-to-end, idempotência, CDC, outputs Gold e testes/lint.
- Logs completos: `logs/silver_transform.jsonl`.

---

Voltar ao README: [`README.md`](../README.md)
