.PHONY: venv install fmt lint test gen run clean

venv:
python3 -m venv .venv

install:
. .venv/bin/activate && python -m pip install --upgrade pip wheel setuptools && \
pip install pyspark==3.5.1 delta-spark==3.2.0 && \
pip install pandas pyarrow requests && \
pip install pydantic==2.* python-json-logger && \
pip install pytest ruff black

fmt:
. .venv/bin/activate && black .

lint:
. .venv/bin/activate && ruff check .

test:
. .venv/bin/activate && pytest -q

gen:
. .venv/bin/activate && python scripts/generate_sample_data.py --date $(DATE)

run:
. .venv/bin/activate && ./scripts/run_pipeline.sh $(DATE)

clean:
rm -rf data/lakehouse logs