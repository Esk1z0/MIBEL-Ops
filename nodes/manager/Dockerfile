# Image of the manager's consumer: `mibel-manager consume` (docs/03_diagrams.md §8.1, A-32, A-34).
# Build context: the repository root, because the image needs packages/mibel_common as well:
#   docker compose build consumer          (from nodes/manager/deploy/)
# The root .dockerignore sends only those two directories, never .env files, data or virtual environments.
FROM python:3.12.16-slim-trixie

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# unprivileged system user without a home or a login shell
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin mibel

# mibel_common first and from the repository, never from PyPI (A-32); no dev extras in the image
COPY packages/mibel_common /build/packages/mibel_common
COPY nodes/manager /build/nodes/manager
RUN pip install /build/packages/mibel_common /build/nodes/manager \
    && rm -rf /build

USER mibel
EXPOSE 9108

# healthy while /metrics answers; nothing else depends on it, it only shows in `docker compose ps`
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD ["python", "-c", "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ.get('METRICS_PORT', '9108') + '/metrics', timeout=4)"]

CMD ["mibel-manager", "consume"]
