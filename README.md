# Foundry Stream Lab

[![CI](https://github.com/hyeonsangjeon/foundry-stream-lab/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/hyeonsangjeon/foundry-stream-lab/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/hyeonsangjeon/foundry-stream-lab)](https://github.com/hyeonsangjeon/foundry-stream-lab/releases/latest)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**A vendor-neutral, local-first LLM routing & Kafka chaos lab for separating AI
provider latency from streaming delivery failures.**

Start in 60 seconds with zero cloud credentials. Replay one unchanged workload
across **Fixed → Default/Balanced → Advanced/Cost or Quality** routing profiles,
inject **model throttling**, **consumer slowdown**, **duplicate delivery**, or a
**hot partition**, and compare p50/p95 latency, retries, tokens, safe model mix,
Kafka lag, and partition skew in a privacy-safe live dashboard.

- **Zero-cloud default (60s start):** deterministic 3-profile simulator, Apache
  Kafka 4 KRaft, and the React/SSE dashboard via Docker Compose.
- **OpenAI-compatible local & gateway profiles:** run **Ollama**, **vLLM**, or a
  loopback **LiteLLM Proxy** over `/v1/responses` behind a strict
  anti-DNS-rebinding loopback SSRF guard (`OLLAMA_REQUIRE_LOOPBACK=true`).
- **Full Microsoft Foundry support:** live fixed vs. Model Router deployments
  with keyless Microsoft Entra auth, pinned evaluation tooling, managed tracing,
  and verified sanitized evidence bundles.
- **Server-side OpenTelemetry & Langfuse OTLP export:** attach an OTel Java
  Agent / loopback Collector without exposing OTLP URLs to the browser or
  weakening `connect-src 'self'` CSP.

[60-second quick start](#60-second-quick-start) ·
[OpenAI-compatible profiles](docs/openai-compatible-profiles.md) ·
[OTel & Langfuse export](docs/observability-otel-langfuse.md) ·
[Foundry Compare Run evidence](docs/evidence/2026-07-17-foundry-compare/README.md) ·
[Demo runbook](docs/demo-runbook.md)

![Chaos cause-separation matrix separating AI routing latency and retries from Kafka lag, duplicates, and partition skew](docs/design/chaos-cause-separation.png)

## Why this exists

AI provider failures and streaming pipeline failures look identical from an
application symptom perspective. This lab keeps the request path and telemetry
path decoupled so each fault class leaves a distinct signature:

- **Model throttling (`model_throttling`):** raises bounded retry count and AI
  p95 latency while Kafka lag stays flat.
- **Consumer slowdown (`consumer_slowdown`):** raises Kafka lag and telemetry
  freshness while AI completion rate and provider latency stay stable.
- **Duplicate delivery (`duplicate_delivery`):** increases raw Kafka records by
  25% while idempotent projection deduplicates by `event_id` (1× logical count).
- **Hot partition (`hot_partition`):** concentrates traffic on partition 0
  without fabricating model request failures.

**Compare profiles** replays one unchanged input across the active provider's
profiles as a single sequential, bounded execution, reporting outcomes, p50/p95,
retries, token totals, safe model mix, and fixed-baseline deltas without
retaining prompt or response bodies. See [the Compare Run manual](docs/comparison.md).

![Completed three-profile Compare Run](docs/design/compare-run-simulator-desktop.jpg)

## 60-second quick start

Prerequisites: Docker with Compose support. Zero cloud accounts or API keys are
needed.

```bash
docker compose up --build
```

Open [http://127.0.0.1:8080](http://127.0.0.1:8080). Compose launches Kafka 4
in KRaft mode, initializes `foundry.telemetry.v1` (4 partitions) and
`foundry.telemetry.dlq.v1`, and serves the React dashboard from the Vert.x
gateway. No Azure credentials are read in the default configuration.

### 60-second chaos verification walkthrough

1. Keep **Chat**, **Healthy**, and a short prompt unchanged, then click
   **Compare profiles** to run `fixed → router-default → router-advanced`
   sequentially against the deterministic simulator.
2. Review p95 latency, retries, token totals, and safe model-family mix against
   the fixed baseline. (Simulator routing is explicitly labelled synthetic.)
3. Switch to **Consumer slowdown** and run once: confirm Kafka lag and freshness
   climb while AI latency stays steady.
4. Switch to **Model throttling** and run once: inspect the bounded retry and
   higher AI tail latency in the trace drawer while Kafka lag stays flat.

See [the scenario guide](docs/scenarios.md) and
[the demo runbook](docs/demo-runbook.md) for the full presenter sequence.

### Released container (standalone, zero-Kafka option)

Stable releases are published for both `linux/amd64` and `linux/arm64` with an
SBOM and provenance attestation:

```bash
docker pull ghcr.io/hyeonsangjeon/foundry-stream-lab:1.3.0
docker run --rm -p 127.0.0.1:8080:8080 \
  ghcr.io/hyeonsangjeon/foundry-stream-lab:1.3.0
```

The standalone image defaults to `AI_PROVIDER=simulated` with the in-memory
telemetry transport. Use `docker compose up --build` for the full 4-partition
Kafka KRaft path.

## Architecture

```mermaid
flowchart LR
  UI[React dashboard] --> API[Vert.x gateway]
  API --> PROFILE{Execution profile}
  PROFILE --> SIM[Simulator\nfixed, default, or advanced]
  PROFILE --> LOCAL[OpenAI-compatible loopback\nOllama / vLLM / LiteLLM]
  PROFILE --> FOUNDRY[Microsoft Foundry\nfixed, default router, or advanced router]
  API --> EVENTS[Versioned telemetry v1]
  EVENTS --> KAFKA[(Kafka 4 / KRaft)]
  KAFKA --> VIEW[Idempotent projector]
  VIEW --> SSE[SSE]
  SSE --> UI
```

The request path and telemetry path are deliberately separate. A slow telemetry
consumer does not slow the provider call, and a throttled provider does not
fabricate Kafka lag. See [the architecture notes](docs/architecture.md) for the
component and failure boundaries.

## Provider modes

| Provider | Credentials | Available profiles | Network boundary |
| --- | --- | --- | --- |
| `simulated` (default) | None | `fixed`, `router-default`, `router-advanced` | No outbound provider call |
| `ollama` (OpenAI-compatible) | None | `ollama-fixed` | Loopback `/v1/responses` (Ollama, vLLM, or LiteLLM proxy) |
| `foundry` | Microsoft Entra | `fixed`, `router-default`, `router-advanced` when configured | Microsoft Foundry project endpoint |

There is no automatic local-to-cloud fallback. Selecting `ollama` calls only the
configured loopback OpenAI-compatible endpoint and fails visibly if unreachable;
it never turns a local run into a paid cloud request.

### OpenAI-compatible local and gateway profiles (Ollama / vLLM / LiteLLM)

`AI_PROVIDER=ollama` speaks the OpenAI-compatible `/v1/responses` contract with
`store: false` and enforces `OLLAMA_REQUIRE_LOOPBACK=true` (literal loopback
hostnames only, with no DNS resolution, preventing DNS-rebinding SSRF). Point it
at **Ollama** (`127.0.0.1:11434/v1`), **vLLM** (`127.0.0.1:8000/v1`), or a
loopback-bound **LiteLLM Proxy** (`127.0.0.1:4000/v1`):

```bash
make kafka
cd app && mvn -B package

# Choose a template: ollama.env.example, vllm.env.example, or litellm.env.example
set -a && source docs/profiles/ollama.env.example && set +a
OLLAMA_MODEL='YOUR-LOCAL-MODEL' java -jar target/foundry-stream-lab.jar
```

In a second terminal, serve the dashboard and open
[http://127.0.0.1:5173](http://127.0.0.1:5173):

```bash
cd web && npm ci && npm run dev
```

Ready-to-use templates and gateway router configs live in
[`docs/openai-compatible-profiles.md`](docs/openai-compatible-profiles.md) and
[`docs/profiles/`](docs/profiles/). Because `AI_PROVIDER=ollama` exposes a
single `ollama-fixed` profile, Compare Run stays disabled rather than inventing
router results; raw model names and endpoints are never written to Kafka, SSE,
or `/api/v1/config`.

### Microsoft Foundry fixed vs. Model Router

Use a dedicated non-production Foundry project with a fixed deployment and
separate Model Router deployments. Start Kafka, then run the gateway on the host
so `DefaultAzureCredential` uses your Azure CLI session:

```bash
az login
make kafka

cd app
mvn -B package

AI_PROVIDER=foundry \
EVENT_TRANSPORT=kafka \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
FOUNDRY_PROJECT_ENDPOINT='https://YOUR-RESOURCE.services.ai.azure.com/api/projects/YOUR-PROJECT' \
FOUNDRY_MODEL='YOUR-FIXED-DEPLOYMENT' \
FOUNDRY_ROUTER_DEFAULT_MODEL='YOUR-DEFAULT-BALANCED-ROUTER' \
FOUNDRY_ROUTER_ADVANCED_MODEL='YOUR-ADVANCED-ROUTER' \
FOUNDRY_ROUTER_ADVANCED_PROFILE='cost' \
MAX_CLOUD_REQUESTS_PER_RUN=10 \
java -jar target/foundry-stream-lab.jar
```

In a second terminal:

```bash
cd web
npm ci
npm run dev
```

Open [http://127.0.0.1:5173](http://127.0.0.1:5173). The development server
proxies `/api` to the Java gateway. More setup and managed-identity guidance is
in [docs/foundry.md](docs/foundry.md).

`FOUNDRY_ROUTER_ADVANCED_PROFILE` is display/validation metadata. Configure
Balanced, Cost, or Quality behavior on each Model Router deployment in Foundry
or infrastructure-as-code; changing an environment value does not reconfigure
the deployment per request. The legacy `FOUNDRY_ROUTER_MODEL` and
`FOUNDRY_ROUTER_PROFILE` pair remains supported for existing single-router
setups.

The repository includes repeatable Azure provisioning under `infra/`, a pinned
wrapper around Microsoft's Model Router Auto Evaluation toolkit under
`tools/eval/`, and a content-redacted managed tracing smoke test under
`tools/foundry/`. See [the Foundry guide](docs/foundry.md) for the complete live
workflow; the aggregate benchmark is recorded in
[the live evaluation note](docs/live-evaluation.md), with sanitized artifacts in
the [Compare Run evidence bundle](docs/evidence/2026-07-17-foundry-compare/README.md).

## Server-side OpenTelemetry & Langfuse OTLP export

Distributed traces can be exported to a loopback **OpenTelemetry Collector**,
**Langfuse (v3 `/api/public/otel`)**, or **Azure Monitor** purely on the server
side:

- Attach the standard OpenTelemetry Java Agent (`opentelemetry-javaagent.jar`)
  using [`docs/profiles/otel-langfuse.env.example`](docs/profiles/otel-langfuse.env.example)
  and scrub attributes through
  [`docs/profiles/otel-collector-config.example.yaml`](docs/profiles/otel-collector-config.example.yaml).
- Browser CSP remains locked to `connect-src 'self'` — external OTLP URLs and
  credentials are never accepted by or exposed to the browser.
- Kafka events remain strictly validated against
  [`docs/contracts/telemetry-event-v1.schema.json`](docs/contracts/telemetry-event-v1.schema.json)
  (`additionalProperties: false`) with prompt/response capture disabled
  (`OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=false`).

See [docs/observability-otel-langfuse.md](docs/observability-otel-langfuse.md)
for full setup instructions.

## Verified live evidence

The [v1.2.0 Foundry Compare Run bundle](docs/evidence/2026-07-17-foundry-compare/README.md)
preserves a real fixed/default/advanced run, responsive screenshots, allowlisted
API input/output, curated model responses, local and managed evaluation charts,
content-redacted tracing, Azure Monitor usage, release provenance, checksums,
and the verified resource deletion/purge record. It uses only synthetic prompts
and normalizes cloud resource names and locator IDs.

The earlier [single-profile live capture](docs/evidence/2026-07-16-foundry-live/README.md)
remains available as historical evidence.

## Privacy boundary

Prompts are sent only to the selected provider. Prompt and response bodies are
never published to Kafka, retained by the projection, or stored in the browser.
Provider requests set `store: false`.

Telemetry contains only opaque IDs, workload/scenario aliases, SHA-256 digests,
character counts, timing, attempts, safe error codes, privacy-safe model-family
and route labels, and delivery observations. It excludes credentials, prompts,
responses, project endpoints, raw deployment or local model names, tenants, and
subscriptions. The contract is machine-readable at
[docs/contracts/telemetry-event-v1.schema.json](docs/contracts/telemetry-event-v1.schema.json).

## Development

For local CI parity, use Java 21, Maven 3.9+, Node.js 24, and Python 3.12 (for
evaluation and traffic tooling). Foundry mode also requires the Azure CLI; the
Docker quick start does not.

```bash
make test          # Java tests, frontend lint/tests/build
make backend-test  # Maven verify
make web-test      # ESLint, Vitest, Vite production build
uv run --python 3.12 python -m unittest discover -s tools/eval/tests -p 'test_*.py'
uv run --python 3.12 python -m unittest discover -s tools/github/tests -p 'test_*.py'
make build         # Production container image
```

For credential-free host development, start the backend with
`AI_PROVIDER=simulated EVENT_TRANSPORT=memory`, then start Vite in `web/`.
`AI_MODE` remains a compatibility alias only when `AI_PROVIDER` is absent.

### Project layout

```text
app/                 Java 21 / Vert.x API, providers, transport, projection
web/                 React / TypeScript dashboard
docs/                Architecture, chaos scenarios, OpenAI/OTel/Foundry guides, contracts
docs/profiles/       Ollama, vLLM, LiteLLM, and OTel/Langfuse config templates
tools/               Evaluation, evidence, Foundry tracing, and repository utilities
compose.yaml         Kafka KRaft broker, topics, and application
Dockerfile           Reproducible multi-stage production image
.github/workflows/   Backend, frontend, tooling, and container CI
```

### HTTP surface

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/api/v1/health` | Readiness and active provider/transport |
| `GET` | `/api/v1/config` | Safe dashboard configuration |
| `GET` | `/api/v1/snapshot` | Current bounded projection |
| `GET` | `/api/v1/stream` | One-way Server-Sent Events stream |
| `POST` | `/api/v1/runs` | Start one bounded workload |
| `POST` | `/api/v1/runs/{id}/stop` | Stop the active workload |
| `POST` | `/api/v1/comparisons` | Start one bounded sequential profile comparison |
| `GET` | `/api/v1/comparisons/{id}` | Fetch the privacy-safe comparison export |
| `POST` | `/api/v1/comparisons/{id}/stop` | Stop remaining phases and retries |
| `DELETE` | `/api/v1/session` | Clear ephemeral session state |

## Scope and related repositories

The included broker is ephemeral, unauthenticated, and loopback-bound. This is
a local reliability and chaos lab, not a production Kafka, identity, or
multi-tenant deployment template. Production boundaries are documented in
[SECURITY.md](SECURITY.md).

This repository has an intentionally distinct scope from sibling projects:

- [`vertx-embedded-springboot`](https://github.com/hyeonsangjeon/vertx-embedded-springboot)
  focuses on embedding Vert.x inside Spring Boot for non-blocking event-loop and
  async worker integration architecture. **Foundry Stream Lab** uses standalone
  Vert.x 5 solely as the HTTP/SSE gateway for vendor-neutral LLM routing and
  Kafka failure-injection observability.
- [`foundry-cost-aware-model-routing`](https://github.com/hyeonsangjeon/foundry-cost-aware-model-routing)
  provides offline cost-aware routing benchmark evaluation that complements this
  lab's live latency, retry, and Kafka delivery isolation.
- [`prompt-compression-billing-bench`](https://github.com/hyeonsangjeon/prompt-compression-billing-bench)
  benchmarks prompt token and billing compression alongside this lab's Compare
  Run token deltas.

## Project history

Foundry Stream Lab is a complete 2026 rebuild of the original Kafka metrics
demo. It keeps the useful `event -> Kafka -> projection -> live dashboard`
idea while replacing the legacy Java/runtime path and vendored admin theme with
a focused vendor-neutral LLM routing, chaos-injection, and observability lab
with full Microsoft Foundry support. See
[the migration and provenance note](docs/migration.md).

The rename also means GitHub's rolling traffic window can contain both the old
and canonical repository paths. The
[repository traffic attribution guide](docs/repository-traffic.md) defines the
separate metrics and the repeatable capture workflow; legacy-path views and
repository-level clone totals are not treated as new-name content interest.

## License and provenance

The current rewritten source tree is licensed under the [MIT License](LICENSE).
[NOTICE](NOTICE) preserves the original Vert.x example lineage, and
[third-party notices](THIRD_PARTY_NOTICES.md) cover distributed dependencies.
Historical revisions and releases through `v1.2.0` remain under the license
that accompanied them; the canonical Apache-2.0 text is retained under
[`LICENSES`](LICENSES/Apache-2.0.txt).
