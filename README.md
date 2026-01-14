<img align="center" style='position: fixed' width=50 src="https://github.com/NavajasThomaz/RepositoryModel/blob/main/static/images/3x4Redonda.png?raw=true" />

### <div align="center">Thomaz Colalillo Navajas</div>
<div style="display: inline_block", align="center">
    <a href = "mailto:thomaznavajas@gmail.com"><img src="https://img.shields.io/badge/Gmail-D14836?style=for-the-badge&logo=gmail&logoColor=white" target="_blank"></a>
    <a href="https://www.linkedin.com/in/thomaz-navajas" target="_blank"><img src="https://img.shields.io/badge/-LinkedIn-%230077B5?style=for-the-badge&logo=linkedin&logoColor=white" target="_blank"></a> 
    <a href="https://github.com/NavajasThomaz" target="_blank"><img src="https://img.shields.io/badge/GitHub-100000?style=for-the-badge&logo=github&logoColor=white" target="_blank"></a>
    <a href="https://www.kaggle.com/thomaznavajas" target="_blank"><img src="https://img.shields.io/badge/Kaggle-20BEFF?style=for-the-badge&logo=Kaggle&logoColor=white" target="_blank"></a>
</div>

<div style="display: inline_block", align="center">
    <img align="center" width=900 src="./src/static/images/lakehouse_banner_1700x150.png" />
    <h4>Portfólio enterprise-style de Data Engineering com Spark 3.5 + Delta Lake 3.2</h4>
</div>

<div align="center">
    <img src="https://img.shields.io/badge/python-3.11-blue.svg?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.11">
    <img src="https://img.shields.io/badge/Spark-3.5.x-orange.svg?style=for-the-badge&logo=apachespark&logoColor=white" alt="Spark 3.5.x">
    <img src="https://img.shields.io/badge/Delta%20Lake-3.2.x-0ea5e9.svg?style=for-the-badge&logo=datalake&logoColor=white" alt="Delta Lake 3.2.x">
</div>

Portfólio "enterprise-style" de Data Engineering usando arquitetura Medallion em ambiente local. Inclui ingestão multi-fonte, CDC simulado via MERGE/UPSERT, checagens de qualidade, logging estruturado e publicação de camadas Gold para BI e features de ML.

---
<details open><summary><h1>Sumário</h1></summary>

1. [Visão geral](#visão-geral)
2. [Evidências](#evidências-execução-2026-01-01) (execução 2026-01-01)
3. [Arquitetura em camadas](#arquitetura-em-camadas)
4. [Arquitetura detalhada](#arquitetura-detalhada-doc)
5. [Stack](#stack)
6. [Estrutura de pastas e layout dos dados](#estrutura-de-pastas-e-layout-dos-dados)
7. [Decisões técnicas](#decisões-técnicas-enterprise-style)
8. [Pré-requisitos e setup](#pré-requisitos-macos)
9. [Execução rápida](#execução-rápida-pipeline-end-to-end) (pipeline end-to-end)
10. [Geração de dados de exemplo](#geração-de-dados-de-exemplo-landing)
11. [Logs e inspeções](#logs-e-inspeções-rápidas)
12. [Como funciona por camada](#como-funciona-por-camada)
13. [Testes, lint e format](#testes-lint-e-format)
14. [Métricas sugeridas](#métricas-sugeridas)
15. [Troubleshooting](#troubleshooting-rápido)
16. [Roadmap](#roadmap)
17. [Licença](#licença)
    
</details>

## Visão geral
- Domínio: e-commerce/fintech (caso "NorthwindPay").
- Fontes: arquivos (CSV/Parquet/JSONL) gerados localmente, API pública de câmbio (FX) para enriquecer amount_usd, fallback local de FX, e Postgres opcional via Docker para enriquecer dimensões.
- Saídas Gold: `gold.dim_customer`, `gold.fct_transactions_daily`, `gold.fct_funnel_daily`, `gold.features_customer_30d`.

## Evidências (execução 2026-01-01)
- **Execução end-to-end (`./scripts/run_pipeline.sh 2026-01-01`)**
  - ![End-to-end pt1](src/static/images/end-to-end-pt1.png)
  - ![End-to-end pt2](src/static/images/end-to-end-pt2.png)
- **Logs estruturados**: veja [`logs/silver_transform.jsonl`](logs/silver_transform.jsonl).
- **Idempotência (duas execuções, contagens Gold estáveis)**
  - ![End-to-end2 pt1](src/static/images/end-to-end2-pt1.png)
  - ![End-to-end2 pt2](src/static/images/end-to-end2-pt2.png)
- **CDC (latest wins)**: ![Evidência CDC](src/static/images/evidencia-de-CDC.png)
- **Outputs Gold**
  - Contagens: ![Gold counts](src/static/images/gold-counts.png)
  - Amostra `gold.fct_transactions_daily`: ![Top 10 rows](src/static/images/gold-top-10-rows.png)
- **Testes e lint**
  - ![pytest](src/static/images/pytest-result.png)
  - ![ruff](src/static/images/ruff-check-result.png)
  - ![black](src/static/images/black-result.png)
- **Postgres (Docker)**
  - ![docker compose up -d](src/static/images/docker-postgres.png)
  - ![docker ps healthy](src/static/images/docker-postgres-health.png)

## Arquitetura em camadas
```
          +----------------------+        +----------------------+
          |   Fonte 2: API FX    |        | Fonte 3 (opcional):  |
          | (rates p/ USD)       |        | Postgres (Docker)    |
          +----------+-----------+        | crm.* tables         |
                     |                    +----------+-----------+
+--------------------+-------------------------------+-----------+
| Fonte 1: arquivos (CSV/Parquet/JSONL) em data/landing/...      |
+---------------------------------------------------------------+
                               |
                               v
+---------------------------------------------------------------+
| BRONZE (Delta): ingestão incremental, metadados, schema evol.  |
+---------------------------------------------------------------+
                               |
                               v
+---------------------------------------------------------------+
| SILVER (Delta): tipagem, normalização, dedupe, CDC MERGE, Q.A. |
+---------------------------------------------------------------+
                               |
                               v
+---------------------------------------------------------------+
| GOLD (Delta): BI (dims/fatos/funil) e ML (features 30d)        |
+---------------------------------------------------------------+
```

## Arquitetura detalhada (doc)
- Ver detalhes (camadas, partições, CDC, qualidade, FX, outputs) em [`docs/architecture.md`](docs/architecture.md).

## Stack
- Python 3.11
- Apache Spark (PySpark 3.5.x)
- Delta Lake (delta-spark 3.2.x)
- Docker Compose (Postgres opcional)
- pytest (testes), ruff/black (lint/format)
- logging estruturado em JSON (python-json-logger)

## Estrutura de pastas e layout dos dados
- [`src/lakehouse/`](src/lakehouse/) : código dos jobs
- [`scripts/`](/scripts/) : utilitários (gerar dados, rodar pipeline)
- [`tests/`](/tests/) : testes básicos (pytest)
- [`data/`](/data/) : ignorado no git (dados locais)
- Landing: `data/landing/files/<fonte>/dt=YYYY-MM-DD/*`
- Lakehouse Delta:
  - `data/lakehouse/bronze/<tabela_delta>`
  - `data/lakehouse/silver/<tabela_delta>`
  - `data/lakehouse/gold/<tabela_delta>`

## Decisões técnicas (enterprise-style)
- Particionamento:
  - Bronze: `ingest_date` (data do lote).
  - Silver: `transactions` e `events` derivam `event_date` de `event_ts`; `customers` sem particionamento.
  - Gold: fatos particionados por `date` (overwrite por partição via `replaceWhere`); features por `feature_date`.
- Idempotência: execuções para a mesma data são repetíveis; Bronze dirige ingest_date pelo parâmetro `--date`; Silver usa MERGE por chave (`transaction_id`, `customer_id`, `event_id`); Gold sobrescreve apenas a partição do dia.
- CDC simulado: `transactions_raw` traz `updated_at`; Silver aplica "latest wins" por `transaction_id` + `updated_at` via MERGE.
- Config Delta no Spark (essencial):
  - `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
  - `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`
- Qualidade (fail-fast):
  - Rowcount > 0.
  - PK única (ex.: `transaction_id`).
  - Not null em colunas críticas. Se falhar, o job falha com log estruturado.

## Pré-requisitos (macOS)
- Homebrew, Git, Python 3.11, Java 17 (recomendado para Spark 3.5.x).
- Instalação rápida:
```bash
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
brew update
brew install python@3.11 git openjdk@17
```
- Configure o Java:
```bash
echo 'export JAVA_HOME=$(/usr/libexec/java_home -v 17)' >> ~/.zshrc
echo 'export PATH="$JAVA_HOME/bin:$PATH"' >> ~/.zshrc
source ~/.zshrc
java -version
```

## Setup do ambiente
```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip wheel setuptools
pip install pyspark==3.5.1 delta-spark==3.2.0
pip install pandas pyarrow requests
pip install pydantic==2.* python-json-logger
pip install pytest ruff black
```

## Execução rápida (pipeline end-to-end)
O runner exporta `PYTHONPATH=src` para permitir `python -m lakehouse...`.
```bash
source .venv/bin/activate
./scripts/run_pipeline.sh 2026-01-01
```

## Geração de dados de exemplo (Landing)
```bash
source .venv/bin/activate
python scripts/generate_sample_data.py --date 2026-01-01
```
Arquivos gerados (exemplo):
- `data/landing/files/customers/dt=2026-01-01/customers.csv`
- `data/landing/files/transactions/dt=2026-01-01/transactions.parquet`
- `data/landing/files/events/dt=2026-01-01/events.jsonl`

## Logs e inspeções rápidas
```bash
ls -la logs
tail -n 50 logs/bronze_ingest.jsonl
tail -n 50 logs/silver_transform.jsonl
tail -n 50 logs/gold_publish.jsonl
```

Contagem de uma tabela Gold:
```bash
python -c "from lakehouse.spark import build_spark; from lakehouse.config import get_paths; s=build_spark('check'); p=get_paths(); print(s.read.format('delta').load(str(p.gold/'fct_transactions_daily')).count()); s.stop()"
```

## Como funciona por camada
- Landing: arquivos brutos particionados por `dt=YYYY-MM-DD`.
- Bronze (Delta): ingestão incremental (append) com metadados (`ingestion_file`, `ingestion_ts`, `ingest_date`).
- Silver (Delta): tipagem/normalização, dedupe, enriquecimento FX (`amount_usd`), CDC via MERGE, checagens de qualidade.
- Gold (Delta): consumo para BI (dims, fatos diários, funil) e ML (features 30 dias por cliente).

## Testes, lint e format
```bash
source .venv/bin/activate
pytest -q
ruff check .
black .
```

## Métricas sugeridas
- `elapsed_sec` por job.
- Contagens de linhas ingeridas no Bronze.
- Resultados das checagens de qualidade no Silver.
- Recomenda-se rodar 3 dias (ex.: 2026-01-01 a 2026-01-03) e monitorar tempo total por dia, crescimento de linhas por tabela e custo aproximado (tempo CPU local).

## Troubleshooting rápido
- JAVA_HOME: garanta `export JAVA_HOME=$(/usr/libexec/java_home -v 17)` e PATH com `$JAVA_HOME/bin`.
- Delta não carrega (catálogo/extensão): confirme no Spark builder as configs:
  - `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
  - `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`
- Mismatch de datas no Bronze: use `F.to_date(F.lit(date))` para comparar com `ingest_date` (tipo date).

## Roadmap
- Enriquecimento via Postgres (JDBC) em Silver/Gold.
- Data contracts (schemas versionados).
- Mais checks (integridade referencial, ranges, freshness).
- Observabilidade avançada (métricas por tabela, estatísticas, skew).
- CI (GitHub Actions) para lint/test.

## Licença
MIT.
