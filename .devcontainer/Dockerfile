# Dev environment for the SOSi pair-correlation assessment.
# Docker Hub + Debian + PyPI only, so it also builds on a locked-down work network: no mcr.microsoft.com,
# no ghcr.io, no devcontainer Features.
FROM python:3.14-slim-trixie

# Work network: a TLS-inspecting proxy breaks pip unless its root CA is trusted. See certs/README.md.
COPY certs/ /usr/local/share/ca-certificates/extra/
RUN update-ca-certificates

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_ROOT_USER_ACTION=ignore \
    TZ=America/New_York \
    PIP_CERT=/etc/ssl/certs/ca-certificates.crt \
    REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      git curl jq less sqlite3 tzdata ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# uv is the project tool (`uv sync`, `uv run`), installed from PyPI so it works on the work network.
RUN pip install --no-cache-dir uv==0.13.8
ENV UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/local/bin/python3.14 \
    UV_LINK_MODE=copy

# Non-root user matching the host's uid 1000, so files in the bind-mounted repo stay yours.
RUN useradd -m -u 1000 -s /bin/bash dev

WORKDIR /workspace
