# Horizon web UI: build the Vite app in API mode, then serve it with nginx, which also
# proxies /api/ to the read API on the compose network (same origin, like vercel.json did).
FROM node:22-alpine AS build
WORKDIR /webui
COPY webui/package.json webui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY webui/ ./
ENV VITE_HORIZON_DATA_SOURCE=api
RUN npm run build && npm run verify-production

FROM nginxinc/nginx-unprivileged:1.29-alpine
COPY deploy/homelab/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /webui/dist /usr/share/nginx/html
EXPOSE 8080
