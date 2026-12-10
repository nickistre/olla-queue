# CLAUDE.md

> Single source of truth for agent guidance. `AGENTS.md` is a symlink to this file - edit here only.

## Overview
Olla is a high-performance proxy and load balancer for LLM infrastructure, written in Go. It routes requests across local inference nodes (Ollama, LM Studio, LiteLLM, vLLM, vLLM-MLX, Rapid-MLX, SGLang, llama.cpp, Lemonade, LMDeploy, Docker Model Runner, Text Embeddings Inference, and OpenAI-compatible endpoints). The Anthropic Messages API is supported via passthrough or translation.

Two proxy engines: **Sherpa** (simple, maintenance-mode) and **Olla** (high-performance, where all new engine work goes). Olla is local-only - hosted API providers (Groq, Gemini, etc.) are out of scope.

Full documentation: https://thushan.github.io/olla/

## Commands
```bash
make ready           # Pre-commit gate: test-short + test-race + fmt + vet + lint + align
make ready-tools     # Tools only: fmt + vet + lint + align
make ci-web          # Frontend gate: vitest + svelte-check + font integrity
make test            # All tests          make test-race   # With race detection
make test-stress     # Stress tests       make bench        # All benchmarks
make build           # Optimised binary   make build-local  # Fast build to ./build/olla
make run             # Run                make run-debug    # Run with debug logging
make docker-build-local        # Build amd64 image locally (no goreleaser)
make docker-build-local-arm64  # Build ARM64 image locally (no goreleaser)
make ci              # Full CI pipeline locally
make help            # All targets
```
Always run `make ready` before reporting work complete or committing. `make ready` is Go-only, so also run `make ci-web` when anything under `web/` changed - CI runs it and it catches what `make ready` cannot (svelte-check type errors, frontend test failures).

Specific test patterns:
```bash
go test -v ./internal/adapter/proxy -run TestAllProxies   # or TestSherpa / TestOlla
```

## Project Structure
Hexagonal architecture - domain (`internal/core`) → infrastructure (`internal/adapter`) → application (`internal/app`):

- `main.go` - entry point
- `config.yaml` - default config; `config/config.local.yaml` - user overrides (gitignored)
- `config/profiles/*.yaml` - one profile per backend type (ollama, vllm, vllm-mlx, rapid-mlx, sglang, llamacpp, lemonade, litellm, lmdeploy, dmr, text-embeddings-inference, openai-compatible). `type: "openai"` aliases `openai-compatible`.
- `config/models.yaml` - model configuration
- `internal/core/` - domain layer: `domain/` (entities), `ports/` (interfaces), `constants/`
- `internal/adapter/` - infrastructure: `balancer/`, `health/` (+ circuit breakers), `proxy/` (`sherpa/`, `olla/`, shared `core/`), `registry/`, `translator/` (OpenAI ↔ provider), `unifier/`, `stats/`, `security/`, `discovery/`, `inspector/`, `metrics/`, `converter/`, `filter/`
- `internal/app/` - `handlers/` (HTTP), `middleware/`, `services/`
- `internal/` (other) - `config/`, `router/`, `logger/`, `version/`, `integration/`, `env/`, `util/`
- `pkg/` - reusable: `container/` (DI), `eventbus/` (pub/sub), `pool/` (object pooling), `format/`, `nerdstats/`, `profiler/`
- `test/cmd/ollamock/` - multi-protocol mock backend with fault injection; `test/cmd/mockbackend/` - minimal auth-test backend
- `test/validate/` - `/olla-validate` harness configs; `test/scripts/` - e2e scenarios (auth, load, logic, platform, security, streaming)

### Key Files
- `internal/app/handlers/server_routes.go` - route registration & API setup
- `internal/app/handlers/handler_proxy.go` - request routing logic
- `internal/app/handlers/handler_translation.go` - translation handler with passthrough logic
- `internal/adapter/proxy/{sherpa,olla}/service.go` - proxy engine implementations
- `internal/adapter/translator/` - translation layer; `types.go` (PassthroughCapable interface), `anthropic/` (impl)
- `internal/adapter/stats/translator_collector.go` - translator metrics collector
- `internal/adapter/balancer/sticky.go` - sticky session wrapper
- `internal/core/constants/translator.go` - TranslatorMode and FallbackReason constants
- `internal/core/ports/stats.go` - StatsCollector interface (incl. translator tracking)
- `internal/core/domain/profile_config.go` - AnthropicSupportConfig for backend profiles
- `internal/version/version.go` - build-time version info
- `test/scripts/logic/test-model-routing.sh` - routing & header tests

## API Endpoints
**Internal** (`/internal/...`): `health`, `status`, `status/endpoints`, `status/models`, `stats/models`, `stats/translators`, `stats/sticky` (`{"enabled":false}` when off), `stats/queue` (same), `process`. Plus `/version`.

**Unified models**: `/olla/models` (listing with filtering), `/olla/models/{id}` (by ID or alias).

**Proxy**: `/olla/proxy/` (POST), `/olla/proxy/v1/models` (GET, OpenAI-compatible).

**Provider prefixes** (profile-driven, see `server_routes.go`): `/olla/{ollama,vllm,vllm-mlx,rapid-mlx,sglang,lmdeploy,llamacpp,lemonade,litellm,dmr,tei,text-embeddings-inference}/`, `/olla/lmstudio/` (+ `lm-studio`, `lm_studio` aliases), `/olla/openai/` and `/olla/openai-compatible/` (both served by `openai-compatible.yaml`).

**Translator** (dynamically registered): `/olla/anthropic/v1/messages` (POST, passthrough + translation), `/olla/anthropic/v1/models` (GET), `/olla/anthropic/v1/messages/count_tokens` (POST).

## Response Headers
`X-Olla-Endpoint` (backend name), `X-Olla-Model`, `X-Olla-Backend-Type` (ollama, lm-studio, litellm, vllm, vllm-mlx, rapid-mlx, sglang, llamacpp, lmdeploy, lemonade, openai, openai-compatible, docker-model-runner, omlx, text-embeddings-inference), `X-Olla-Request-ID`, `X-Olla-Response-Time`, `X-Olla-Mode` (`passthrough` or absent for translation), `X-Olla-Routing-{Strategy,Decision,Reason}`, `X-Olla-Sticky-Session` (hit/miss/repin/bypass/disabled; `bypass` = served by an endpoint with `sticky_sessions: false`, pin kept), `X-Olla-Sticky-Key-Source`, `X-Olla-Session-ID`, `X-Olla-Queue-Wait-Ms` (only when the request waited in the queue), `X-Olla-Reasoning-Conflict` (comma-separated reasoning fields that lost to a higher-precedence one).

## Architecture Notes
- **Translator layer** - API format translation (e.g. OpenAI ↔ Anthropic) with passthrough optimisation. **Passthrough mode**: when a backend natively supports the Anthropic Messages API (vLLM, vLLM-MLX, Rapid-MLX, SGLang, LMDeploy, llama.cpp, LM Studio, Ollama, oMLX, Docker Model Runner), requests bypass translation entirely.
- **Translator metrics** - thread-safe per-translator stats (passthrough/translation rates, fallback reasons, latency, streaming breakdown) in `stats/translator_collector.go`.
- **Sticky sessions** - optional decorator on the endpoint selector that pins multi-turn conversations to the backend that handled the first turn, maximising KV-cache reuse. 64-bit FNV-1a hashed keys, TTL + LRU bounded, purged on routable→non-routable health transitions (`balancer/sticky.go`).
- **Request queue** - optional outermost decorator (`balancer/queue.go`), wrapping sticky and the strategy. Reserves a slot inside `Select` and releases it in `DecrementConnections` (paired 1:1 per attempt in `proxy/core/retry.go`); overflow waits FIFO with skip-ahead, no dispatcher goroutine. A request needs room on the endpoint AND on its model (a grouped model skips the endpoint limit unless `max_concurrent` sets it). Endpoint limit: `max_concurrent` > discovered total > `queue.default_slots`. Per endpoint, `slot_refresh_interval` overrides the queue-wide one (the discoverer runs a timer to the next due endpoint) and `discover_slots: false` skips probing it entirely. Model limits are discovered only (`balancer/queue_capacity.go`: llama-swap `/running`, llama.cpp router `/models`, then `/props?model=…&autoload=false` once per load: a model still loaded with the same identity, i.e. llama-swap `/running` `cmd` or router `status.args`, reuses its cached count, because every request llama-swap dispatches, GETs included, resets that model's `ttl`; no identity means re-probe every refresh), keyed by the backend-served name (alias-aware via `proxy/core.ResolvedModelName`). Select returns a per-request endpoint copy so release finds the right model slot. External load (`balancer/queue_busy.go`, `queue.track_external_load`): backend-reported running requests minus Olla's own count as taken; llama-swap via live `/api/events` inflight feed (never `/upstream/<m>/slots`, which loads models), llama.cpp via `/slots` polling; an invalid reading clears it (fail open). Endpoint `slot_groups` (first glob match) add a third limit per group: `max_concurrent` > slots of loaded members > default. Unloaded models on llama-swap/router get a cold gate of 1. Within a swap domain (group, else endpoint) a request never runs beside in-flight work (own or external) for a different model when either is cold (`swapConflictLocked`): a cold request waits for the domain to drain even with free slots, and the outgoing model's requests wait while a cold one loads; both-loaded models coexist. A cold waiter past `warm_first_max_wait` makes new requests for the loaded model in its domain queue (`drainingLocked`) so it can't starve; llama-swap `modelStatus` events trigger debounced re-discovery. Stage 2 dispatch: `sticky_sessions.hold_seconds` makes a request wait for its busy pinned endpoint (pin read via `StickySessionWrapper.Peek`, which never touches stats/TTL; a per-waiter timer re-dispatches when the hold lapses); `queue.warm_first_max_wait` runs requests for loaded models before cold ones until the age cap; `queue.swap_grace` holds cold requests (new and queued) for a short while after a loaded model's request finishes on its swap domain (group, else endpoint), timer-woken, never past the warm-first cap; endpoint `queue_after` makes an overflow endpoint, usable only once a request's age (`since`, including prior retry waits from `QueueOutcome.Wait`) passes it; delays are tiers computed per request in `delayView.of`: an endpoint's delay is waived when no up candidate with a shorter `queue_after` is left (each tier on its own, so a paid tier keeps its delay while a slow local tier is waived), or when it has `queue_after_skip_pinned` and is the request's live pin (pin peek is wired even with `hold_seconds: 0`); among free endpoints only the lowest effective delay tier is offered (`delayView.lastResort`); per-waiter timer-woken; `queue.cold_swap_after` leaves cold candidates out while another up candidate has the model loaded until the request's age passes it, never the pinned one (sticky hold governs pins), and such cold candidates don't count as a shorter tier for the waiver; free endpoints are narrowed loaded > unknown > cold before the inner strategy picks. Health: the queue keeps its own down set (unhealthy callback via `PurgeDeadEndpoints`, cleared by the recovery hook or a newer routable endpoint copy), since a waiter's endpoint copies are stale; on recovery, waiters re-run the handler's endpoint lookup (`ContextQueueRefreshKey`, `handler_queue_refresh.go`) and take new endpoints of a type they already had. Embeddings batches (`ContextInputCountKey`, from the body inspector's `InputCount`) weigh `min(inputs, limit)` slots on llama.cpp, router and llama-swap endpoints only (others weigh 1), yet still need just one free slot to start; `inUse`/`modelInUse`/`groupInUse` count slots and `inFlight`/`modelInFlight`/`groupInFlight` count requests, so `ObserveBusy` subtracts slots from llama.cpp `/slots` and requests from llama-swap's feed (`BackendBusy.Unit`). Full/timed-out queue gives 503 + `Retry-After`.
- **Reasoning translation** - `adapter/reasoning/` parses every reasoning input shape (`reasoning{}` > `reasoning_effort` > `chat_template_kwargs`/budget fields > `include_reasoning`/`think`) into one `Intent` and renders it in the endpoint's `ReasoningDialect` (openrouter, llamacpp, vllm, sglang, ollama, lmstudio, openai, passthrough). The dialect is resolved at load in `discovery/repository.go` (endpoint `reasoning_dialect` > `openrouter.ai` host on openai-compatible > profile `request.reasoning_dialect` > passthrough; `proxy.reasoning_translation: false` makes all passthrough). `proxy/core.RewriteReasoningForEndpoint` runs per attempt after the alias rewrite, from the original bytes the retry handler rewinds to, so failover to another backend type re-renders. Only chat/completions and Ollama `/api/chat`/`/api/generate`; no reasoning field means a byte-identical body. The Anthropic translator maps `thinking`/`output_config.effort` into `reasoning{}`.
- **Capability routing** - only model-less requests are narrowed by capability (vision, tools, embeddings, TEI `rerank`/`classification` from the path); a request naming a model skips it. The capabilities must all sit on one model. TEI kinds (embedding, reranker, classifier) come from `/info` `model_type` and are never `text-generation`.
- **Load balancing** - priority-based recommended for production.
- **Version management** - build-time injection via `internal/version`.

## Testing Strategy
Unit (isolation) · integration (full request flow through engines) · benchmark (balancers, engines, repos) · security (rate/size limits, `test/scripts/security/`) · stress (under load) · script (e2e, `test/scripts/`).

### Validation Harness (`/olla-validate`)
Agent-driven end-to-end validation against mock backends - no Docker, no real inference, CI-safe. Defined in `.claude/skills/olla-validate/`.

- `/olla-validate --quick` - 5–10 min gate after major changes
- `/olla-validate --nightly` - multi-hour pre-release gate (chaos, soak, Sherpa pass, forced-translation pass, benchmarks)
- No flag - prompts for depth

Gates on `make ready` first, then boots seven `test/cmd/ollamock` instances (ports 19431–19437) plus two Olla instances (`test/validate/config.validate*.yaml`, ports 41141/41142) and fans out parallel agents per area. Reports land in `test/results/`. ollamock speaks OpenAI, Ollama-native, LM Studio, Lemonade and Anthropic wire formats with runtime fault injection via `/_mock/behaviour` (see `test/cmd/ollamock/README.md`). Full docs: `docs/content/development/validation.md`.

## Development Guidelines
- **Go 1.27** - the `go` line sets the minimum and the GODEBUG defaults; `toolchain go1.27.4` sets the toolchain CI and releases build with (setup-go reads it). Raise the toolchain line, not the `go` line, to pick up stdlib security patches.
- Australian English for comments and documentation. No em-dashes.
- Comment on **why**, not **what**. Concise and direct.
- Production code must not panic - guard closes with CAS or `sync.Once`.
- Always run `make ready` before committing, plus `make ci-web` if `web/` changed.
- modernize linter enforced

## Dependencies (Endorsed)
Do not add dependencies unless explicitly asked.
```go
"github.com/docker/go-units"     // Human-readable sizes
"github.com/json-iterator/go"    // High-performance JSON
"github.com/puzpuzpuz/xsync/v4"  // Concurrent maps/counters
"github.com/tidwall/gjson"       // Fast JSON parsing
"github.com/jellydator/ttlcache" // TTL cache
"github.com/rs/cors"             // CORS middleware (off by default)
"golang.org/x/sync"              // errgroup
"golang.org/x/time"              // rate limiting
```

## Sub-Agent Delegation
CRITICAL: delegate work to the appropriate subagent; use the main context only for orchestration and task decomposition.

- Code review / code changes → language subagent (e.g. Go Architect) or reviewer/implementer
- Research / exploration → explore subagent
- Testing → test subagent
