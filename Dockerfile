FROM python:3.12-slim AS backend
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.lock .
RUN pip install --disable-pip-version-check --no-cache-dir -r requirements.lock
COPY agent_platform agent_platform
COPY migrations migrations
COPY alembic.ini .
USER 10001:10001

FROM python:3.12-slim AS mock
COPY deploy/mock_model.py /app/mock_model.py
USER 10001:10001
CMD ["python", "/app/mock_model.py"]

FROM node:22-alpine AS build
WORKDIR /web
COPY web/package*.json ./
RUN npm ci --no-fund --no-audit
COPY web/ ./
RUN npm run build

FROM nginx:alpine AS web
COPY deploy/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /web/dist /usr/share/nginx/html
