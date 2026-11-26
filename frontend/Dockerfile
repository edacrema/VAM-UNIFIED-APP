# Build context: repository root, filtered by Dockerfile.dockerignore.
FROM node:24.13.0-bookworm-slim@sha256:4660b1ca8b28d6d1906fd644abe34b2ed81d15434d26d845ef0aced307cf4b6f AS build
WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY frontend/index.html frontend/tsconfig.json frontend/vite.config.ts ./
COPY frontend/src ./src
COPY contracts/fixtures/editor-v1.json /app/contracts/fixtures/editor-v1.json
ARG VITE_API_BASE_URL
ARG VITE_MFI_API_BASE_URL=""
ARG VITE_VAM_API_BASE_URL=""
ENV VITE_API_BASE_URL=${VITE_API_BASE_URL}
ENV VITE_MFI_API_BASE_URL=${VITE_MFI_API_BASE_URL}
ENV VITE_VAM_API_BASE_URL=${VITE_VAM_API_BASE_URL}
RUN node -e "for (const [k, req] of [['VITE_API_BASE_URL', true], ['VITE_MFI_API_BASE_URL', false], ['VITE_VAM_API_BASE_URL', false]]) { const v = process.env[k]; if (!v) { if (req) throw new Error(k + ' required'); continue; } const u = new URL(v); if (u.protocol !== 'https:' || u.origin !== v) throw new Error(k + ' must be an explicit HTTPS origin'); }" \
    && npm run build

FROM nginxinc/nginx-unprivileged:1.30.4-alpine@sha256:adf5042a17f4ecdd200c595fa9ffd1be37efb18f89a830bd1a00e4ab4d59d42c AS production
COPY frontend/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/frontend/dist /usr/share/nginx/html
USER 101:101
EXPOSE 8080
ENTRYPOINT ["nginx"]
CMD ["-g", "daemon off;"]
