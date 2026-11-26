# Build only from scripts/build_packaging_context.py output.
ARG PYTHON_IMAGE=python:3.12.4-slim-bookworm@sha256:a3e58f9399353be051735f09be0316bfdeab571a5c6a24fd78b92df85bcb2d85
ARG RUNTIME=standalone
ARG INCLUDE_GEMINI_SDK=true
ARG INCLUDE_AWS_SDK=false
FROM ghcr.io/astral-sh/uv:0.10.7@sha256:edd1fd89f3e5b005814cc8f777610445d7b7e3ed05361f9ddfae67bebfe8456a AS uv
FROM ${PYTHON_IMAGE} AS common
ARG INCLUDE_GEMINI_SDK
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
COPY locks /locks
RUN if [ "$INCLUDE_GEMINI_SDK" = "true" ]; then \
      uv venv --python /usr/local/bin/python /opt/model-sdk \
      && uv pip install --python /opt/model-sdk/bin/python --require-hashes -r /locks/sdk.lock \
      && uv pip check --python /opt/model-sdk/bin/python; \
    else \
      mkdir -p /opt/model-sdk; \
    fi

FROM common AS standalone-deps
ARG INCLUDE_AWS_SDK
RUN uv venv --python /usr/local/bin/python /opt/runtime \
    && uv pip install --python /opt/runtime/bin/python --require-hashes -r /locks/core.lock -r /locks/auth.lock \
    && if [ "$INCLUDE_AWS_SDK" = "true" ]; then \
         uv pip install --python /opt/runtime/bin/python -r /locks/aws-requirements.in; \
       fi \
    && uv pip check --python /opt/runtime/bin/python

FROM common AS vam-deps
ARG INCLUDE_AWS_SDK
ENV UV_PROJECT_ENVIRONMENT=/opt/runtime
RUN uv sync --frozen --no-dev --no-editable --project /locks/integration \
    && if [ "$INCLUDE_AWS_SDK" = "true" ]; then \
         uv pip install --python /opt/runtime/bin/python -r /locks/aws-requirements.in; \
       fi \
    && uv pip check --python /opt/runtime/bin/python

FROM ${RUNTIME}-deps AS selected
RUN /opt/runtime/bin/python -c "import site; from pathlib import Path; Path(site.getsitepackages()[0], 'mfi-package.pth').write_text('/opt/service\\n')"

FROM ${PYTHON_IMAGE} AS production
COPY --from=selected /opt/runtime /opt/runtime
COPY --from=selected /opt/model-sdk /opt/model-sdk
COPY app /opt/service/app
RUN useradd --uid 10001 --no-create-home --home-dir /tmp/mfi --shell /usr/sbin/nologin mfi \
    && mkdir -p /tmp/mfi/matplotlib \
    && chown -R 10001:10001 /tmp/mfi
ENV PATH=/opt/runtime/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONUTF8=1 \
    PYTHON_DOTENV_DISABLED=1 MPLBACKEND=Agg OPENBLAS_NUM_THREADS=1 \
    TMPDIR=/tmp/mfi MPLCONFIGDIR=/tmp/mfi/matplotlib HOME=/tmp/mfi \
    GEMINI_PYTHON=/opt/model-sdk/bin/python PORT=8080
WORKDIR /tmp/mfi
USER 10001:10001
EXPOSE 8080
STOPSIGNAL SIGTERM
ENTRYPOINT ["/opt/runtime/bin/python", "-m", "app.mfi_supervisor"]
CMD ["api"]

