FROM python:3.11.13-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY alembic.ini ./
COPY migrations ./migrations
RUN pip install --no-cache-dir '.[api]'

RUN groupadd --system --gid 10001 api \
    && useradd --system --uid 10001 --gid api --home-dir /app --no-create-home api

USER 10001:10001

EXPOSE 8000
CMD ["sh", "-c", "alembic upgrade head && uvicorn stock_market_platform.api.app:app --host 0.0.0.0 --port 8000 --proxy-headers --forwarded-allow-ips \"${FORWARDED_ALLOW_IPS:-127.0.0.1}\""]
