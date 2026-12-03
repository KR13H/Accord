# Accord Workshop – one small image: builds the phone app, then runs the slim Python server.
# Build from the repo root:  docker compose -f deploy/workshop/docker-compose.yml build

# ---- 1. build the web app (only workshop.html is used) ----
FROM node:22-alpine AS web
WORKDIR /web
ENV CYPRESS_INSTALL_BINARY=0
COPY friday-insights/package.json friday-insights/package-lock.json ./
RUN npm ci --no-audit --no-fund --loglevel=error
COPY friday-insights/ ./
RUN npx vite build

# ---- 2. run the server ----
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    WORKSHOP_DB_PATH=/data/workshop.db WORKSHOP_STATIC_DIR=/app/static \
    WORKSHOP_TRUST_PROXY=1 WORKSHOP_COOKIE_SECURE=1
WORKDIR /app
COPY cloud-backend/requirements-workshop.txt .
RUN pip install --no-cache-dir -r requirements-workshop.txt
# Copy ONLY the workshop code – none of the old Accord modules or data.
COPY cloud-backend/workshop_server.py ./
COPY cloud-backend/routes/__init__.py cloud-backend/routes/workshop_routes.py cloud-backend/routes/workshop_auth.py ./routes/
COPY deploy/workshop/backup.py ./
COPY --from=web /web/dist/workshop.html ./static/workshop.html
COPY --from=web /web/dist/assets ./static/assets
COPY --from=web /web/dist/workshop ./static/workshop
# Run as a normal user, never root.
RUN useradd --system --uid 10001 --home /app workshop && mkdir -p /data && chown workshop /data
USER workshop
VOLUME ["/data"]
EXPOSE 8000
HEALTHCHECK --interval=60s --timeout=5s CMD python -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8000/healthz',timeout=4)"
CMD ["uvicorn", "workshop_server:app", "--host", "0.0.0.0", "--port", "8000", "--ws", "none", "--proxy-headers", "--forwarded-allow-ips", "*", "--no-server-header"]
