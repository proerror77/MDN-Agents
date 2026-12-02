FROM lukemathwalker/cargo-chef:latest-rust-1.97.0-slim AS chef
WORKDIR /app

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
ARG CARGO_BUILD_JOBS
RUN if [ -n "$CARGO_BUILD_JOBS" ]; then \
      cargo chef cook --locked --release -p mdn-agents-api --recipe-path recipe.json --jobs "$CARGO_BUILD_JOBS"; \
    else \
      cargo chef cook --locked --release -p mdn-agents-api --recipe-path recipe.json; \
    fi
COPY . .
RUN if [ -n "$CARGO_BUILD_JOBS" ]; then \
      cargo build --locked --release -p mdn-agents-api --bins --jobs "$CARGO_BUILD_JOBS"; \
    else \
      cargo build --locked --release -p mdn-agents-api --bins; \
    fi

FROM debian:trixie-slim
ARG MDN_AGENTS_IMAGE_TAG=local
ARG MDN_AGENTS_GIT_SHA=unknown
ARG MDN_AGENTS_BUILD_TIME=unknown
ENV MDN_AGENTS_IMAGE_TAG=${MDN_AGENTS_IMAGE_TAG}
ENV MDN_AGENTS_GIT_SHA=${MDN_AGENTS_GIT_SHA}
ENV MDN_AGENTS_BUILD_TIME=${MDN_AGENTS_BUILD_TIME}
LABEL org.opencontainers.image.title="mdn-agents-api" \
      org.opencontainers.image.revision="${MDN_AGENTS_GIT_SHA}" \
      org.opencontainers.image.version="${MDN_AGENTS_IMAGE_TAG}" \
      org.opencontainers.image.created="${MDN_AGENTS_BUILD_TIME}"
WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        bubblewrap \
        ca-certificates \
        curl \
        jq \
    && rm -rf /var/lib/apt/lists/* \
    && bwrap --version \
    && useradd --create-home --shell /usr/sbin/nologin mdn-agents
COPY --from=builder /app/target/release/mdn-agents-api /usr/local/bin/mdn-agents-api
COPY --from=builder /app/target/release/mdn-agents-worker /usr/local/bin/mdn-agents-worker
COPY AGENTS.md README.md Dockerfile.agent-sandbox ./
COPY config ./config
COPY db ./db
COPY docs/agent-remote-computer-plan.md ./docs/agent-remote-computer-plan.md
COPY docs/architecture.md ./docs/architecture.md
COPY docs/drafts/context-os-memory-architecture.md ./docs/drafts/context-os-memory-architecture.md
COPY docs/ecommerce-platform-closed-loop.md ./docs/ecommerce-platform-closed-loop.md
COPY docs/enterprise-product-completion-contract.md ./docs/enterprise-product-completion-contract.md
COPY docs/mdn-agents-roadmap-v2.md ./docs/mdn-agents-roadmap-v2.md
COPY docs/runbooks/agent-sandbox-runtime-drill.md ./docs/runbooks/agent-sandbox-runtime-drill.md
COPY docs/runtime-truth-audit.md ./docs/runtime-truth-audit.md
COPY docs/stage2-completion-audit.md ./docs/stage2-completion-audit.md
COPY docs/three-repo-integration-architecture.md ./docs/three-repo-integration-architecture.md
COPY docs/whiskey-adoption-completion-audit.md ./docs/whiskey-adoption-completion-audit.md
COPY docs/whiskey-adoption-status.md ./docs/whiskey-adoption-status.md
COPY docs/workflow-pack-manifest-contract.md ./docs/workflow-pack-manifest-contract.md
COPY schemas ./schemas
COPY packs ./packs
COPY web ./web
COPY scripts ./scripts
COPY deploy ./deploy
USER mdn-agents
EXPOSE 8787
CMD ["mdn-agents-api"]
