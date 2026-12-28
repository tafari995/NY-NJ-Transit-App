FROM python:3.12-slim

WORKDIR /app

# Copy uv from its official image — no curl/wget needed
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Dependency layer (re-runs only when pyproject.toml or uv.lock change)
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen

# Application source (individual files so the image stays lean and hot-reload
# volume mounts only cover what developers actually edit)
COPY app.py db.py routes.py secrets_utils.py \
     transit_general.py transit_alerts.py \
     path_arrivals.py lirr_arrivals.py mnr_arrivals.py subway_arrivals.py njt_arrivals.py ./
COPY data/ ./data/

EXPOSE 8000

# stdlib-only health check — no dependency on httpx being on PATH
HEALTHCHECK --interval=10s --timeout=5s --start-period=20s --retries=5 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/api/health')"

CMD ["uv", "run", "uvicorn", "app:asgi", \
     "--host", "0.0.0.0", "--port", "8000", \
     "--reload", "--reload-exclude", ".venv"]
