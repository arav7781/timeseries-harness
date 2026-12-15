# TimeSeries Harness: the API, the web UI, the agent and the local scheduler in one image.
#
#   docker build -t timeseries-harness:0.1.0 .
#   docker run -p 8765:8765 -v tsh-workspace:/workspace timeseries-harness:0.1.0      → http://localhost:8765
#
# Pick the connectors and model providers at build time (pyproject extras, space-separated):
#   docker build --build-arg EXTRAS="web anthropic azure databricks" -t timeseries-harness:0.1.0 .
# Behind a proxy that inspects TLS, hand the build its CA certificate (used by the build only, not kept in the image):
#   docker build --secret id=ca,src=corp-ca.pem -t timeseries-harness:0.1.0 .
# On Kubernetes, install the Helm chart in src/tsharness/deploy/helm/timeseries-harness (or use Settings → Deploy).

ARG PYTHON=3.12

FROM python:${PYTHON}-slim AS build
ARG EXTRAS="web excel anthropic"
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_PROJECT_ENVIRONMENT=/opt/tsh
WORKDIR /src
# a CA bundle that also trusts the build secret "ca" when one is given
RUN --mount=type=secret,id=ca,required=false sh -ec '\
      if [ -s /run/secrets/ca ]; then cat /etc/ssl/certs/ca-certificates.crt /run/secrets/ca > /tmp/ca.pem; \
      else cp /etc/ssl/certs/ca-certificates.crt /tmp/ca.pem; fi; \
      PIP_CERT=/tmp/ca.pem pip install --no-cache-dir --disable-pip-version-check "uv>=0.5"'
COPY pyproject.toml uv.lock README.md ./
# dependencies first (cached while only the source changes), then the project itself
RUN --mount=type=cache,target=/root/.cache/uv sh -ec '\
      SSL_CERT_FILE=/tmp/ca.pem uv sync --frozen --no-dev --no-install-project $(for e in $EXTRAS; do printf -- "--extra %s " "$e"; done)'
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv sh -ec '\
      SSL_CERT_FILE=/tmp/ca.pem uv sync --frozen --no-dev --no-editable $(for e in $EXTRAS; do printf -- "--extra %s " "$e"; done)'

FROM python:${PYTHON}-slim
LABEL org.opencontainers.image.title="TimeSeries Harness" \
      org.opencontainers.image.description="Agentic forecasting, planning and execution for supply chain" \
      org.opencontainers.image.source="https://github.com/arav7781/timeseries-harness" \
      org.opencontainers.image.licenses="MIT"
RUN useradd --create-home --uid 10001 --user-group tsh && mkdir -p /workspace && chown tsh:tsh /workspace
COPY --from=build /opt/tsh /opt/tsh
ENV PATH=/opt/tsh/bin:$PATH PYTHONUNBUFFERED=1 NUMBA_CACHE_DIR=/tmp/numba TSH_IN_CONTAINER=1
USER 10001
WORKDIR /workspace
EXPOSE 8765
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8765/api/health', timeout=4)" || exit 1
ENTRYPOINT ["tsh"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8765", "--project", "/workspace"]
