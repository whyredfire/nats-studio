FROM node:22-slim AS web
WORKDIR /src
RUN npm install -g pnpm@9.9.0
COPY pnpm-lock.yaml pnpm-workspace.yaml ./
COPY apps/desktop/package.json apps/desktop/
COPY packages/ns-bindings/package.json packages/ns-bindings/
RUN pnpm install --frozen-lockfile
COPY apps/desktop apps/desktop
COPY packages packages
RUN VITE_WEB=1 VITE_DEFAULT_NATS_URL=nats://nats:4222 pnpm --filter nats-studio-desktop build

FROM rust:1.96.1-alpine AS server
RUN apk add --no-cache musl-dev ca-certificates
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p nats-studio-server \
    && cp target/release/nats-studio-server /usr/local/bin/

FROM scratch
COPY --from=server /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=server /usr/local/bin/nats-studio-server /usr/local/bin/
COPY --from=web /src/apps/desktop/dist /app/dist
ENV NS_BIND=0.0.0.0:8080 NS_DATA_DIR=/data NS_STATIC_DIR=/app/dist
VOLUME /data
EXPOSE 8080
CMD ["nats-studio-server"]
