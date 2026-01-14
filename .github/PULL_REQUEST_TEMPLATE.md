# Contexto
Descreva o problema/feature e a motivação.

# O que foi feito
- [ ] Item 1
- [ ] Item 2

# Como testar
```bash
source .venv/bin/activate
pytest -q
./scripts/run_pipeline.sh 2026-01-01
```
Adicione comandos adicionais se necessário.

# Evidências
Inclua logs/prints relevantes:
- [ ] Logs do job (JSONL)
- [ ] Contagens/outputs Gold
- [ ] Screenshots/artefatos (opcional)

# Checklist
- [ ] black .
- [ ] ruff check .
- [ ] pytest -q
- [ ] README/Docs atualizados (se aplicável)
- [ ] Mudança idempotente (re-run seguro)