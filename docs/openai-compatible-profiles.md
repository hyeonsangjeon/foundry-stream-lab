# OpenAI-compatible local and gateway profiles

Foundry Stream Lab's `AI_PROVIDER=ollama` adapter speaks the standard
OpenAI-compatible `/v1/responses` contract over HTTP with `store: false`. Any
local runtime or loopback model gateway that serves `POST {OLLAMA_BASE_URL}/responses`
— including **Ollama**, **vLLM**, and a loopback **LiteLLM Proxy** — can run
inside the lab without Azure credentials and without weakening the loopback SSRF
guard.

## Supported loopback targets

| Target | Default loopback URL | Config template | Typical role |
| --- | --- | --- | --- |
| **Ollama** | `http://127.0.0.1:11434/v1` | [`docs/profiles/ollama.env.example`](profiles/ollama.env.example) | Single local model on CPU/GPU/Apple Silicon |
| **vLLM** | `http://127.0.0.1:8000/v1` | [`docs/profiles/vllm.env.example`](profiles/vllm.env.example) | High-throughput OpenAI-compatible local serving |
| **LiteLLM Proxy** | `http://127.0.0.1:4000/v1` | [`docs/profiles/litellm.env.example`](profiles/litellm.env.example) + [`litellm-config.example.yaml`](profiles/litellm-config.example.yaml) | Local loopback gateway routing across Ollama/vLLM or upstream providers |

## Security and privacy invariants

All OpenAI-compatible profiles share the exact same guardrails enforced in
`AppConfig` and `OllamaProvider`:

- **Strict anti-DNS-rebinding loopback guard (`OLLAMA_REQUIRE_LOOPBACK=true`)**:
  The gateway validates `OLLAMA_BASE_URL` strictly against literal loopback host
  strings (`localhost`, `127.0.0.1`, `::1`, `[::1]`, `0:0:0:0:0:0:0:1`) **without
  performing DNS resolution**. Keep `OLLAMA_REQUIRE_LOOPBACK=true` enabled so a
  hostname resolving to loopback cannot bypass the local-only policy via DNS
  rebinding.
- **Strict URL hygiene and bounded HTTP**: `OLLAMA_BASE_URL` rejects userinfo
  (embedded credentials), query strings, and fragments. The HTTP client disables
  redirects (`HttpClient.Redirect.NEVER`), enforces a 30-second timeout, and caps
  responses at 1 MiB.
- **Zero silent cloud fallback**: When the local runtime or loopback gateway is
  stopped or returns an error, the lab records `OLLAMA_UNAVAILABLE` or
  `OLLAMA_HTTP_<status>` visibly and never reroutes requests to Microsoft
  Foundry.
- **No raw model or endpoint leakage**: Every outbound request sets `"store": false`.
  Neither `OLLAMA_BASE_URL` nor `OLLAMA_MODEL` is written to Kafka, SSE, or
  `/api/v1/config`. Telemetry strictly obeys
  [`docs/contracts/telemetry-event-v1.schema.json`](contracts/telemetry-event-v1.schema.json)
  and emits only bounded labels (`provider_alias: "ollama-local"`,
  `model_profile: "ollama-fixed"`, `selected_route: "local"`,
  `model_family: "Local model"`).
- **Single-profile honesty**: `AI_PROVIDER=ollama` exposes one profile
  (`ollama-fixed`), so **Compare profiles** remains disabled rather than
  fabricating multi-router telemetry. Use `AI_PROVIDER=simulated` (credential-free)
  or `AI_PROVIDER=foundry` for sequential three-profile Compare Runs, or swap
  `OLLAMA_MODEL` between LiteLLM aliases across runs to compare gateway latency
  and retry behavior under identical Kafka chaos scenarios.

## Quick start by runtime

Start the ephemeral Kafka 4 KRaft broker once and package the gateway JAR:

```bash
make kafka
cd app && mvn -B package
```

Start the dashboard in a second terminal and open `http://127.0.0.1:5173`:

```bash
cd web && npm ci && npm run dev
```

### 1. Ollama (`127.0.0.1:11434`)

Pull a local model first (`ollama pull qwen2.5:7b`), then start the gateway:

```bash
set -a && source docs/profiles/ollama.env.example && set +a
OLLAMA_MODEL='qwen2.5:7b' java -jar app/target/foundry-stream-lab.jar
```

### 2. vLLM (`127.0.0.1:8000`)

Bind vLLM exclusively to loopback with its OpenAI-compatible Responses endpoint
enabled:

```bash
vllm serve YOUR-HF-OR-LOCAL-MODEL --host 127.0.0.1 --port 8000
```

Then start the gateway against the loopback vLLM server:

```bash
set -a && source docs/profiles/vllm.env.example && set +a
OLLAMA_MODEL='YOUR-VLLM-SERVED-MODEL-NAME' java -jar app/target/foundry-stream-lab.jar
```

### 3. LiteLLM Proxy (`127.0.0.1:4000`)

LiteLLM lets you keep provider credentials and model routing tables inside a
loopback proxy while Foundry Stream Lab remains credential-free and loopback-locked:

```bash
litellm --host 127.0.0.1 --port 4000 --config docs/profiles/litellm-config.example.yaml
```

Then point Foundry Stream Lab at the loopback LiteLLM proxy:

```bash
set -a && source docs/profiles/litellm.env.example && set +a
OLLAMA_MODEL='local-router-fast' java -jar app/target/foundry-stream-lab.jar
```

Because `OllamaProvider` intentionally sends no `Authorization` header, keep the
local LiteLLM listener bound strictly to `127.0.0.1` (never `0.0.0.0` without an
infrastructure auth/TLS layer) and keep upstream API keys exclusively inside
LiteLLM's server process.

## Chaos testing local gateways

Once connected, inject scenarios one at a time in the Live Lab console to verify
cause separation against your local runtime:

- **Healthy**: confirm baseline p50/p95 model latency and balanced 4-partition
  Kafka distribution.
- **Consumer slowdown**: confirm Kafka lag and telemetry freshness rise while
  your local model latency stays flat.
- **Duplicate delivery**: confirm raw Kafka records increase by 25% without
  double-counting logical completions.
- **Model throttling**: confirm bounded retry behavior increases AI tail latency
  without fabricating Kafka lag.
- **Hot partition**: confirm lane 0 skew appears without inventing model errors.
