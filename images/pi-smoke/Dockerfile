# syntax=docker/dockerfile:1

FROM golang:1.27.1-bookworm AS go-build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /out/a8s-box ./cmd/a8s-box \
 && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /out/a8s-platform-smoke ./cmd/a8s-platform-smoke

FROM node:22.23.5-bookworm-slim AS harness-build
RUN corepack enable
WORKDIR /app
COPY runtime/pi/package.json runtime/pi/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY runtime/pi/tsconfig.json runtime/pi/tsconfig.build.json ./
COPY runtime/pi/src ./src
RUN pnpm build && pnpm prune --prod

FROM node:22.23.5-bookworm-slim AS harness
ENV NODE_ENV=production
WORKDIR /app
COPY --from=harness-build /app/package.json /app/pnpm-lock.yaml ./
COPY --from=harness-build /app/node_modules ./node_modules
COPY --from=harness-build /app/dist ./dist
USER node
ENTRYPOINT ["node", "/app/dist/main.js"]

FROM debian:bookworm-slim AS box
COPY --from=go-build /out/a8s-box /usr/local/bin/a8s-box
RUN mkdir -p /work /state /content && chown -R 10001:10001 /work /state
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/a8s-box"]

FROM debian:bookworm-slim AS platform
COPY --from=go-build /out/a8s-platform-smoke /usr/local/bin/a8s-platform-smoke
COPY dist/pi-smoke-packages /opt/a8s/packages
RUN chmod -R a+rX /opt/a8s/packages
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/a8s-platform-smoke"]

FROM node:22.23.5-bookworm-slim AS chat-build
RUN corepack enable
WORKDIR /src
COPY sdk/ts/package.json sdk/ts/pnpm-lock.yaml sdk/ts/tsconfig.json ./sdk/ts/
COPY sdk/ts/src ./sdk/ts/src
RUN pnpm --dir sdk/ts install --frozen-lockfile && pnpm --dir sdk/ts build
COPY web/pi-chat/package.json web/pi-chat/pnpm-lock.yaml web/pi-chat/tsconfig.json ./web/pi-chat/
COPY web/pi-chat/src ./web/pi-chat/src
COPY web/pi-chat/sdk/tsconfig.json ./web/pi-chat/sdk/
COPY web/pi-chat/sdk/src ./web/pi-chat/sdk/src
COPY web/pi-chat/public ./web/pi-chat/public
RUN corepack prepare pnpm@10.33.4 --activate
RUN pnpm --dir web/pi-chat install --frozen-lockfile \
 && pnpm --dir web/pi-chat build \
 && pnpm --dir web/pi-chat prune --prod

FROM node:22.23.5-bookworm-slim AS chat
ENV NODE_ENV=production
WORKDIR /app/web/pi-chat
COPY --from=chat-build /src/web/pi-chat/package.json ./
COPY --from=chat-build /src/web/pi-chat/node_modules ./node_modules
COPY --from=chat-build /src/web/pi-chat/dist ./dist
COPY --from=chat-build /src/web/pi-chat/public ./public
USER node
ENTRYPOINT ["node", "/app/web/pi-chat/dist/server.js"]
