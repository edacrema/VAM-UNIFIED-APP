FROM ghcr.io/astral-sh/uv:0.10.7@sha256:edd1fd89f3e5b005814cc8f777610445d7b7e3ed05361f9ddfae67bebfe8456a AS uv
FROM python:3.12.4-slim-bookworm@sha256:a3e58f9399353be051735f09be0316bfdeab571a5c6a24fd78b92df85bcb2d85 AS builder
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/runtime
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-editable && uv pip check --python /opt/runtime/bin/python

FROM python:3.12.4-slim-bookworm@sha256:a3e58f9399353be051735f09be0316bfdeab571a5c6a24fd78b92df85bcb2d85
COPY --from=builder /opt/runtime /opt/runtime
WORKDIR /app
COPY app /app/app
COPY main.py /app/main.py
RUN useradd --uid 10001 --no-create-home --home-dir /tmp/vam --shell /usr/sbin/nologin vam     && mkdir -p /tmp/vam/matplotlib     && chown -R 10001:10001 /tmp/vam
ENV PATH=/opt/runtime/bin:$PATH \
    PYTHONPATH=/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1 \
    PYTHON_DOTENV_DISABLED=1 \
    MPLBACKEND=Agg \
    OPENBLAS_NUM_THREADS=1 \
    TMPDIR=/tmp/vam \
    MPLCONFIGDIR=/tmp/vam/matplotlib \
    HOME=/tmp/vam \
    GEMINI_PYTHON=/opt/runtime/bin/python \
    MFI_ENABLED=false \
    MB_ENABLED=false \
    SO_ENABLED=false \
    PORT=8080
USER 10001:10001
EXPOSE 8080
STOPSIGNAL SIGTERM
CMD ["sh", "-c", "exec uvicorn main:app --host 0.0.0.0 --port ${PORT:-8080}"]
