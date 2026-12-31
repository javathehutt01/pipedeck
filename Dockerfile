# syntax=docker/dockerfile:1.20
# Imagem do Pipedeck: a tela, o binário e nada mais.
#
#   docker build -t pipedeck .                              imagem final
#   docker build --target binary -o type=local,dest=dist .  só o binário, para uma máquina sem Docker
#
# O binário sai para a arquitetura de quem constrói. A versão com amd64 e arm64 nasce em .github/workflows/release.yml,
# com uma máquina de cada arquitetura: compilar DataFusion e librdkafka por emulação leva horas.

# ---------------------------------------------------------------- tela
FROM node:26-slim@sha256:a74d637856659a6f5bb7e8e815a0c9c0be1901711ae0d0279c1e8a53e8d0c27e AS web
WORKDIR /src/web
COPY web/package.json web/pnpm-lock.yaml ./
# O Node não traz mais o corepack. A versão do pnpm vem do package.json, sem a soma que fica depois do "+".
RUN npm install --global --silent "$(node -p 'require("./package.json").packageManager.split("+")[0]')"
RUN --mount=type=cache,target=/root/.local/share/pnpm/store pnpm install --frozen-lockfile
COPY web/ ./
RUN pnpm build

# ---------------------------------------------------------------- binário
# O bookworm tem uma glibc mais antiga que a da imagem final. Assim o binário também abre no Debian 12 e no Ubuntu 24.04.
FROM rust:1.101.0-slim-bookworm@sha256:caa025454039d15b7ee1b7b546feda744fd691614fb9a9299c92b33459e0d7de AS build
# librdkafka, aws-lc e zstd são código C. O rdkafka usa OpenSSL, e ele entra estático: a imagem final não tem libssl.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends cmake g++ libssl-dev make perl pkg-config \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "/usr/lib/$(gcc -print-multiarch)" /usr/lib/openssl-static
ENV OPENSSL_STATIC=1 \
    OPENSSL_LIB_DIR=/usr/lib/openssl-static \
    OPENSSL_INCLUDE_DIR=/usr/include \
    CARGO_INCREMENTAL=0 \
    CARGO_TERM_COLOR=never
# Limite as tarefas em uma máquina com pouca memória: cada uma pede até 2 GB. Vazio usa todos os núcleos.
ARG CARGO_BUILD_JOBS
WORKDIR /src

# Primeiro só as dependências, com crates vazios no lugar dos nossos. Esta camada só muda com o Cargo.lock.
COPY Cargo.toml Cargo.lock ./
COPY --parents crates/*/Cargo.toml crates/*/build.rs crates/*/benches ./
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    for crate in crates/*/; do mkdir -p "$crate/src" && : > "$crate/src/lib.rs"; done \
    && rm crates/pipedeck/src/lib.rs && echo 'fn main() {}' > crates/pipedeck/src/main.rs \
    && ${CARGO_BUILD_JOBS:+env CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS} cargo build --release --locked --package pipedeck

COPY crates/ crates/
COPY --from=web /src/web/dist/ web/dist/
# O cargo compara datas. Sem o touch, ele acha que os crates vazios ainda valem.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    find crates -name '*.rs' -exec touch {} + \
    && ${CARGO_BUILD_JOBS:+env CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS} cargo build --release --locked --package pipedeck \
    && install -D target/release/pipedeck /out/pipedeck \
    && mkdir /out/data \
    && /out/pipedeck --version

FROM scratch AS binary
COPY --from=build /out/pipedeck /pipedeck

# ---------------------------------------------------------------- imagem final
# Só glibc, certificados e o usuário sem privilégio. Não tem shell nem gerenciador de pacotes.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS runtime
ARG VERSION=dev
LABEL org.opencontainers.image.title="Pipedeck" \
      org.opencontainers.image.description="Pipelines de dados em um binário só" \
      org.opencontainers.image.source="https://github.com/javathehutt01/pipedeck" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="$VERSION"
COPY --from=build /out/pipedeck /pipedeck
# A pasta já nasce com o dono certo, e um volume novo herda isso.
COPY --from=build --chown=65532:65532 /out/data /data
ENV PIPEDECK_LISTEN=0.0.0.0:8090 \
    PIPEDECK_METRICS_LISTEN=0.0.0.0:9090 \
    PIPEDECK_DATA_DIR=/data
USER 65532:65532
WORKDIR /data
VOLUME /data
EXPOSE 8090 9090
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=6 CMD ["/pipedeck", "healthcheck"]
ENTRYPOINT ["/pipedeck"]
