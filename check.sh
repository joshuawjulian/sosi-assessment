#!/usr/bin/env bash
set -euo pipefail
uv run ruff check .
uv run ruff format .
if git ls-files --cached --others --exclude-standard '*.sql' | grep -q .; then
  uv run sqlfluff lint .
fi
uv run mypy src tests
uv run pytest
