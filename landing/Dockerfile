# Multi-stage production Dockerfile for StreamForge Frontend
FROM node:22.14-alpine AS builder

WORKDIR /app

# Install dependencies cleanly using lockfile
COPY package*.json ./
RUN npm ci

# Copy application source
COPY . .

# Vite bakes VITE_* env vars at build time
ARG VITE_API_BASE_URL=http://localhost:8000
ENV VITE_API_BASE_URL=${VITE_API_BASE_URL}

RUN npm run build

FROM nginx:1.27-alpine AS runtime

# Remove default site config and apply hardened non-root nginx config
RUN rm -f /etc/nginx/conf.d/default.conf \
    && chown -R nginx:nginx /usr/share/nginx/html /var/cache/nginx /var/log/nginx

COPY nginx.conf /etc/nginx/nginx.conf
COPY --from=builder --chown=nginx:nginx /app/dist /usr/share/nginx/html

USER nginx

EXPOSE 4173

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -qO- http://127.0.0.1:4173/healthz || exit 1

CMD ["nginx", "-g", "daemon off;"]
