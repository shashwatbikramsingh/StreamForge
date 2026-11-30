# Multi-stage Dockerfile for StreamForge Frontend
FROM node:20-alpine AS builder
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY . .
RUN npm run build

FROM nginx:alpine
RUN sed -i 's/listen       80;/listen       4173;/g; s/listen  \[::\]:80;/listen  \[::\]:4173;/g' /etc/nginx/conf.d/default.conf \
    && sed -i 's|index  index.html index.htm;|index  index.html index.htm;\n        try_files $uri $uri/ /index.html;|g' /etc/nginx/conf.d/default.conf
COPY --from=builder /app/dist /usr/share/nginx/html
EXPOSE 4173
CMD ["nginx", "-g", "daemon off;"]

