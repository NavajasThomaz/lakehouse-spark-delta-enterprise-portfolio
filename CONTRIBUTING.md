# Guia de Contribuição

Obrigado por considerar contribuir com este projeto. Siga as orientações abaixo para manter o fluxo saudável e consistente.

## Pré-requisitos
- Python 3.11+
- Java 17 (para Spark 3.5.x)
- Docker (opcional, apenas para Postgres)

## Setup local
```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip wheel setuptools

pip install pyspark==3.5.1 delta-spark==3.2.0
pip install pandas pyarrow requests
pip install pydantic==2.* python-json-logger
pip install pytest ruff black
```

## Padrão de branches
- `main`: estável
- `develop`: integração
- `feat/*`, `fix/*`, `docs/*`: trabalho diário

## Commits (Conventional Commits)
Exemplos:
- `feat: add silver merge logic`
- `fix: correct ingest_date handling`
- `docs: improve run instructions`
- `test: add transform unit tests`

## Qualidade antes de abrir PR
```bash
source .venv/bin/activate
black .
ruff check .
pytest -q
```
Opcional (smoke): `./scripts/run_pipeline.sh 2026-01-01`

## Checklist recomendada de PR
- README/Docs atualizados quando necessário.
- Mudança idempotente (re-run não duplica nem corrompe).
- Logs estruturados (JSON) com contexto suficiente.

## O que revisar em PRs
- Idempotência (rodar duas vezes não deve duplicar).
- Evolução de schema (bronze tolerante; silver/gold controlados).
- Checagens de qualidade e mensagens de erro claras.
- Logs estruturados e rastreáveis.