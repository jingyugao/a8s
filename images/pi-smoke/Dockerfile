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
