---
title: Request Queue - Olla
description: Cap in-flight requests per backend and queue the overflow until a slot frees.
---

# Request Queue

> :memo: **Default Configuration**
> ```yaml
> proxy:
>   queue:
>     enabled: false
> ```
> The request queue is **opt-in**. Set `enabled: true` under `proxy.queue` to activate it.
>
> **Environment Variables**: `OLLA_PROXY_QUEUE_ENABLED`, `OLLA_PROXY_QUEUE_MAX_SIZE`, `OLLA_PROXY_QUEUE_TIMEOUT`

Without the queue, Olla forwards every request as soon as it arrives. The backend then queues internally, where Olla can't see it. A burst can land on one busy node while another sits idle, and the load balancer has nothing to work with except a connection count.

With the queue on, each endpoint has a number of **slots**. Olla only sends a request to an endpoint with a free slot. When every candidate endpoint is full, the request waits in Olla until a slot frees anywhere it can go, and is then routed to that endpoint.

## How it works

- **Slot reservation**: picking an endpoint and claiming one of its slots happen in a single step, so concurrent requests can never over-commit an endpoint.
- **Release**: the slot is released when the response finishes (or fails, or the client disconnects). Releasing a slot immediately dispatches the oldest waiting request that can use it.
- **FIFO with skip-ahead**: waiting requests are served oldest first. A request whose endpoints are all still full is skipped, so a request for a busy model never holds up one for an idle model.
- **Underlying strategy**: the configured `load_balancer` (and sticky sessions, if enabled) still choose between endpoints. They only ever see endpoints with a free slot.
- **Retries**: each failover attempt reserves and releases its own slot.

Nothing is written to the client while it waits, so streaming and non-streaming requests queue the same way.

## Slots per endpoint and per model

A request is only sent to an endpoint that has room at two levels:

- **The endpoint** is under its own limit, and
- **the model** the request will run is under its limit on that endpoint, when the backend reports one.

Both levels matter when one node runs several models at once (llama-swap, or llama.cpp's router mode). Each model is its own llama-server with its own `--parallel` slots. The node's total says nothing about how many requests any single model can take. Take a node running `qwen` with 2 slots and `llama` with 3: its total is 5, but a third `qwen` request waits even while the node has room.

### Endpoint limit

Resolved in this order:

1. `max_concurrent` on the endpoint in `discovery.static.endpoints`.
2. **Discovered** from the backend when `queue.discover_slots` is true (the default): the total of the slots below.
3. `queue.default_slots` (default `1`).

### Model limits

Model limits are only ever discovered. Discovery applies to `llamacpp`, `openai-compatible` and `openai` endpoints, including ones with `max_concurrent` set:

- **llama-swap**: `GET /running` lists the loaded models. Olla asks each newly `ready` model for `GET /props?model=<id>&autoload=false` and records its `total_slots`.
- **llama.cpp router mode** (`--models-dir` / `--models-preset`): `GET /models` lists models with a `status`. Each newly `loaded` one is asked for `/props?model=<id>&autoload=false` the same way.
- **llama.cpp, single model**: `GET /props` gives `total_slots` (the server's `--parallel`). With only one model there is no separate per-model limit.

Only models the backend already reports as loaded are probed, so a probe never loads or swaps a model. llama.cpp router mode also honours `autoload=false`; llama-swap ignores it.

A model is probed once per load, not on every refresh. While it stays loaded with the same identity (llama-swap's `/running` `cmd`, which includes `--parallel`, or a router's `status.args`), its count is reused. This matters on llama-swap. Every request it dispatches to a model, a `GET /props` included, resets that model's `ttl` idle timer. A probe every `slot_refresh_interval` would therefore stop a loaded model from ever unloading. A model whose identity changes is probed again, and so is one that unloads and comes back. A backend that reports no identity is probed on every refresh, as before.

On a multi-model node, a model that isn't loaded gets a limit of **1** until the backend reports it ready (the cold-model gate). The first request starts the load. Further requests wait in Olla's queue rather than piling up behind the load inside the backend. The model's real slot count is learnt as soon as it is ready.

A swap domain (the model's slot group, else the whole endpoint) holds one model at a time, and its limit is the loaded model's slot count. When that model runs with `--parallel` above 1, there is free room that a request for another model could take, forcing a swap while the loaded model's requests are still running. So within a swap domain, a request never runs alongside in-flight requests for a different model, Olla's or another client's, whenever either of the two models is cold:

- A request for a model that isn't loaded waits until the domain is idle, even if slots are free.
- While that request is in flight (its model is loading), requests for the outgoing model wait too. Discovery still reports the outgoing model as loaded until the swap shows up, and letting them through would swap straight back.
- Two models that are both loaded, on a backend that keeps several in memory, run side by side as usual.

A request waiting for a swap has to wait for the domain to drain. Once it has waited `warm_first_max_wait` (see below), or at once when that is `0`, new requests for the loaded model in that domain queue behind it instead of taking free slots. Without that, steady traffic for the loaded model could keep the domain busy forever.

On llama-swap, a model starting, finishing its load or stopping triggers re-discovery of that node about half a second after its events settle. Olla's view of what's loaded therefore follows a swap almost immediately, rather than waiting up to `slot_refresh_interval`.

### Slot groups

On one node, some models may share a resource while others don't. On a llama-swap node, for example, GPU models swap in and out of one GPU, while an embedding model runs from system RAM alongside them. The node's total slots then overstate what a GPU model can use. While `qwen3.6` holds the GPU's one slot, a request for `qwen3.8` sees four free embedding slots and would be sent along, forcing a swap under the running request.

`slot_groups` splits an endpoint's models into separate pools, each acting like its own node:

```yaml
discovery:
  static:
    endpoints:
      - name: taki
        url: http://taki:8080
        type: openai-compatible
        slot_groups:
          - name: taki-embeddings
            models: ["nomic-embed-*"]
          - name: taki-gpu
            models: ["*"]          # everything else
            max_concurrent: 1      # optional
```

- A model joins the **first** group with a matching pattern (`*` wildcard, case-insensitive). Models in no group are only bounded by the endpoint and their own model limit.
- A group's limit is its `max_concurrent`, else the slots of its **currently loaded** models, else `default_slots`. Counting only loaded models is what makes a swap group work: with `qwen3.6` (1 slot) loaded, `taki-gpu` has 1 slot, and a `qwen3.8` request waits until `qwen3.6` is idle. Then llama-swap swaps, as intended.
- A request needs room in its group and its model. The endpoint-wide limit also applies only when `max_concurrent` sets it: a discovered total counts only loaded models, so it would let a busy group block an idle one beside it. Traffic from other clients counts against the group too.

The model name is the one the backend serves. If an [alias](model-aliases.md) maps to different names on different endpoints, each endpoint's limit is looked up under its own name.

The list of loaded models refreshes every `queue.slot_refresh_interval`, and newly loaded models are probed then. An endpoint can set its own `slot_refresh_interval`, or turn discovery off with `discover_slots: false`. Turning it off is useful for an endpoint that would only answer the probes with errors, such as a hosted service; it then uses `max_concurrent` or `default_slots`, and gets no [external load](#traffic-from-other-clients) tracking. A failed probe keeps the last known value. When a model is unloaded, its limit is dropped on the next refresh. If nothing is loaded, the endpoint falls back to `default_slots` rather than 0. When a refresh finds more slots, waiting requests are dispatched straight away.

For backends that can't be probed (Ollama, vLLM, SGLang and others), set `max_concurrent` to match the backend's own concurrency, for example `OLLAMA_NUM_PARALLEL`.

## Choosing what runs next

When a slot frees, or a new request arrives, three rules decide which request runs and where.

### Hold for a busy sticky backend

With [sticky sessions](sticky-sessions.md) on, each conversation is pinned to the backend holding its KV cache. Normally, if that backend is busy and another is free, the request goes to the free one and the pin moves, so the cache is lost and the next turn starts cold. Set `proxy.sticky_sessions.hold_seconds` to make the request wait for its own backend instead:

```yaml
proxy:
  sticky_sessions:
    enabled: true
    hold_seconds: 30   # 0 (default) = move at once
```

- A request waits up to `hold_seconds` for its pinned backend, then takes any free one.
- This applies to new requests as well as queued ones. A new request whose pinned backend is busy queues even if other backends are free.
- A pin that has expired (`idle_ttl_seconds`), or that points at a backend unable to serve this request, causes no hold.
- Looking up the pin doesn't count as sticky traffic and doesn't extend the session.

The Queue tab tags a holding request **holding**. Its Dispatched tile counts how many holds **kept** their backend and how many **moved** after the hold ran out.

### Loaded models first

`proxy.queue.warm_first_max_wait` (default `10s`) reorders the queue so a swap isn't forced while work for the loaded model is waiting. Requests whose model is already loaded on a backend they can use run before requests that would load or swap a model.

- Among requests of the same kind, order is still arrival order.
- A request that has waited longer than `warm_first_max_wait` is served strictly in arrival order, so a request needing a swap can't starve. On a multi-slot backend, it also stops new requests for the loaded model from taking free slots in its swap domain, so the domain can drain (see [Model limits](#model-limits)).
- Set it to `0` for strict arrival order.

The Queue tab tags such requests **cold**: no backend they can use has their model loaded.

#### Swap grace

Reordering only helps requests that are already waiting. In a turn-by-turn session (a chat, a coding agent), the next turn arrives a second or two after the last one finishes, while the client reads the reply or runs a tool. In that gap the slot is free and nothing warm is queued, so a waiting request for another model takes it and the session's model is swapped out. The next turn then waits for a swap back.

`proxy.queue.swap_grace` (default `0`, off) closes that gap. When a request for a loaded model finishes, requests that would swap that model out wait up to `swap_grace` for its next request:

- It applies per swap domain: the model's slot group, else the whole endpoint. A request that can run elsewhere without a swap, or on a backend that doesn't report what's loaded, isn't held.
- A request that has waited `warm_first_max_wait` is no longer held, so `swap_grace` must be shorter than it. With `warm_first_max_wait: 10s`, `2s` to `5s` suits most clients.
- New requests are held too, so a request arriving during the grace can't take the slot ahead of one already waiting.

The Queue tab tags a request held this way **grace**.

### Prefer a backend with the model loaded

When several backends have room, the request goes to one with its model already loaded. Next come backends that don't report what they have loaded (Ollama, vLLM and others), and last ones that would have to load the model. The configured `load_balancer` (priority, least connections, round robin) then picks among that set.

#### Cold swap hold

That preference only chooses among backends with room. When the backend with the model loaded is busy and another one is free but would have to load the model, the request takes the free one at once and forces a load (and on a swap node, a swap). `proxy.queue.cold_swap_after` (default `0`, off) makes it wait a little for the warm backend first:

- While some up backend has the model loaded, backends that would have to load it are left out until the request has waited `cold_swap_after`. If the warm backend frees up first, the request goes there.
- Such a cold backend also stops counting as a faster tier for [overflow delays](#overflow-endpoints): a slower endpoint with `queue_after` that has the model loaded takes the request with no delay rather than waiting for the cold one.
- A live sticky pin outranks it. A pinned request is governed by `sticky_sessions.hold_seconds` instead, so with a longer hold it waits for its pinned backend past `cold_swap_after`.
- With no backend warm, nothing is held: the request loads the model wherever the other rules send it.
- Must be shorter than `proxy.queue.timeout`.

### Overflow endpoints

Some endpoints should only take a request that has already waited a while: a paid or remote OpenAI-compatible service, a slow spare machine, a node shared with other work. Set `queue_after` on the endpoint to make it an overflow endpoint, and `max_concurrent` to cap how much it takes at once:

```yaml
discovery:
  static:
    endpoints:
      - name: spill
        url: https://example-provider.com/api
        type: openai-compatible
        priority: 10
        auth:
          type: bearer
          token: "${SPILL_API_KEY}"
        max_concurrent: 2
        queue_after: 5m
        discover_slots: false   # nothing to discover on a hosted service
        sticky_sessions: false  # keep conversations pinned to local backends

proxy:
  queue:
    enabled: true
    timeout: 10m    # must be longer than any queue_after
```

- A request may use the endpoint only once it has waited `queue_after` in the queue. Local endpoints serve everything else.
- It's a last resort. When an old enough request finds both a local endpoint free (even one needing a model swap) and the overflow endpoint free, it goes local. Among several free endpoints with delays, the one with the shortest effective delay wins.
- Delays form tiers. An endpoint's delay is waived when no up endpoint with a shorter `queue_after` could serve the request, because all are down or the model exists only on the delayed ones: there is nothing faster to wait for. Each tier is waived on its own, so with a fast node (no delay), a slower spare node (`queue_after: 30s`) and a paid service (`queue_after: 5m`), the spare node takes requests at once while the fast node is down, and the paid service still waits its 5 minutes. With both local nodes down the paid service takes requests at once.
- `queue_after_skip_pinned: true` lets a request whose sticky pin is this endpoint use it with no delay, so a conversation that spilled onto a slower node keeps its KV cache there (with `hold_seconds`, it waits for that node when busy). Unpinned requests still wait out the delay. Needs `queue_after`.
- A retry after a failed attempt keeps the time it already spent queued.
- A sticky pin to an overflow endpoint without `queue_after_skip_pinned` doesn't hold a new request there, so a conversation's next turn returns to a local backend.
- With sticky sessions on, set `sticky_sessions: false` on the overflow endpoint. Otherwise a request that spills over moves the conversation's pin there, and the next turn loses the local backend's KV cache. With the option set, the pin stays on the local backend, and a later turn holds for it under `hold_seconds`.
- If the remote service names the model differently, map it with a [model alias](model-aliases.md).
- `queue_after` needs `proxy.queue.enabled`, and must be shorter than `proxy.queue.timeout`. Both are checked at startup.
- A hosted service can't report slots. Set `discover_slots: false` on it so the queue doesn't probe it every `slot_refresh_interval`.

The Queue tab tags an overflow endpoint **after 5m** (its delay), and an **Overflowed** tile counts the requests sent to overflow endpoints since startup, per endpoint. The same counts are `overflowed` in `/internal/stats/queue`, overall and on each endpoint.

## Traffic from other clients

Olla counts its own requests against each limit, but a backend may also be serving clients that never pass through this Olla, such as another Olla instance or a script calling it directly. Without knowing that, Olla sees a slot as free while the backend is busy. The request then queues inside the backend, out of sight, and can run past `response_header_timeout`.

With `queue.track_external_load` on (the default), Olla watches what each discovered backend reports as running. Slots busy beyond Olla's own requests count as taken:

- **llama-swap**: a live subscription to `GET /api/events`. Its in-flight messages give a snapshot on connect, then one update per request start and finish, each naming the model. Olla never polls llama-swap's `/upstream/<model>/slots`, because that path loads a model that isn't running. On a node with an exclusive swap group, that would evict whatever is loaded.
- **llama.cpp**: `GET /slots` every `queue.busy_poll_interval` (default `1s`), counting slots with `is_processing`. In router mode it calls `/slots?model=<id>&autoload=false` per loaded model.

Olla takes the backend's count of running requests and subtracts its own at that moment. A request of Olla's that the backend hasn't registered yet can only make that count too low. A request that just finished can count against it until the next reading, which is milliseconds on llama-swap and at most one poll on llama.cpp. When outside traffic eases off, waiting requests are dispatched straight away.

If a reading isn't available, the outside count is cleared and Olla counts only its own traffic. That covers a dropped llama-swap feed and a llama-server started with `--no-slots`. Olla never blocks on stale data.

The Queue tab shows outside traffic as a blue `+N` next to Olla's own count, per endpoint, slot group and model.

### Embedding batches

llama.cpp runs one embeddings request with several inputs across its `--parallel` slots, one input per slot. On a backend discovery identifies as llama.cpp, a llama.cpp router or llama-swap, an embeddings request whose `input` is an array of N texts or token arrays counts as N slots, up to the limit it is held to (the model's own, else its slot group's, else the endpoint's). Without this, the slots the batch fills would show up as `+N` outside traffic, and Olla would see them as free until the next `/slots` reading.

- A batch still needs only one free slot to start, so a large batch isn't starved behind single requests.
- Other backends (TEI, vLLM and the rest) batch internally rather than per slot, so a request there always counts as one.
- `in_use` in `/internal/stats/queue` counts slots; `requests` beside it counts the requests holding them. Hover over an endpoint's slots in the Queue tab to see both.
- llama-swap's in-flight feed counts requests, not slots, so Olla subtracts its own request count from that reading and its slot count from a llama.cpp `/slots` reading.
- A batch keeps its full count until its response finishes, even while its last few inputs run. That only ever holds slots slightly too long.

## Offline endpoints

The queue follows the health checker, not the request's own view of the endpoints, which was fixed when the request arrived:

- **An endpoint goes offline**, reported by the health checker or by a request failing to connect to it. Waiting requests stop being handed it, even when its slots free up because its in-flight requests failed. A request with no other candidate left gets a `503` straight away instead of waiting out `queue.timeout`.
- **An endpoint recovers**, coming back as healthy, busy or warming. Waiting requests can use it again. A request that arrived while it was offline didn't have it as a candidate, so it re-runs its endpoint lookup and adds the endpoint if the lookup now returns it.
- **An endpoint starts serving the model.** Each time model discovery registers an endpoint's models, on its regular cycle or after a recovery, waiting requests that don't have it re-run their lookup in the same way. In both cases the endpoint must be the same backend type as the request's other candidates. A request using a model alias or per-endpoint paths only takes it if those already cover it. An endpoint skipped for its type is logged at debug level.

A request that fails to connect is retried as usual: the retry handler marks the endpoint unhealthy and selects again through the queue. A backend that crashes partway through a response can't be retried, and Olla doesn't treat it as down from that alone, so the next waiter may make one failed connection attempt to it before being queued again for another endpoint.

## When a request can't be served

| Situation | Response |
|-----------|----------|
| Queue already holds `max_size` requests | `503` with `Retry-After: 1` |
| Waited longer than `queue.timeout` | `503` with `Retry-After: 1` |
| Every endpoint the request could use went unhealthy while it waited | `503` |
| Olla is shutting down | `503` |
| Client disconnected while waiting | Request is dropped from the queue |

## Observability

- `X-Olla-Queue-Wait-Ms`: a response header present when the request waited. It holds the total wait across retry attempts.
- `GET /internal/stats/queue`: current depth, peak depth, counters (enqueued, dispatched, timed out, rejected, cancelled), average and maximum wait, and per-endpoint `slots`, `in_use` (slots held), `requests` (requests holding them) and `slot_source` (`config`, `discovered` or `default`), with a `models` list giving each model's own `slots` and `in_use`. Returns `{"enabled": false}` when the queue is off.

```bash
curl http://localhost:40114/internal/stats/queue | jq
```

`/internal/stats/queue` also lists every waiting request, oldest first, with:
- request ID and client IP
- model and user agent
- the endpoint its sticky session is pinned to, if any
- when it entered the queue

The client IP honours `X-Forwarded-For` / `X-Real-IP` only from `server.rate_limits.trusted_proxy_cidrs` when `trust_proxy_headers` is on. Otherwise it is the connecting address. `/internal/status` carries a small `queue` summary (depth, peak, max size, wait counters, and the enqueued, overflowed, left, timed-out and queue-full counts) while the queue is on.

### Dashboard

While the queue is on, the dashboard at `/internal/ui/` shows it in three places:
- **Activity chart:** a dashed queue-depth line, with the current depth in the readout.
- **Overview tiles:** "Waiting now" (depth against `max_size`), "Queue avg wait" and "Queue wait range" (min–max), which match "Avg latency" and "Latency range". Both cover every wait since startup, including requests that timed out or whose client left while waiting. "Queued requests" counts every request that waited in the queue since startup, with how many overflowed, were turned away (timed out, or rejected because the queue was full) and left. Queue-full rejections never entered the queue, so they are not in the count. Overflowed also counts requests sent straight to an overflow endpoint without waiting.
- **Queue tab:** summary tiles, including "Slots in use" (slots taken across every online endpoint, by Olla and by other clients, with how many rows are full or cold) and "Lost" (queued requests dropped because every endpoint they could use went offline). Below them, the waiting requests and each endpoint's slot usage, including where its limit came from and each model's use against its own limit. An endpoint with slot groups gets one row per group, labelled `endpoint (group)`, plus an `endpoint (ungrouped)` row for models outside every group. Each row has a status:
  - **Available**: a slot is free.
  - **Busy**: every slot is taken, or, for a group, the endpoint's `max_concurrent` is reached. New requests wait.
  - **Cold**: no model in the group (or, for an endpoint without groups, on the endpoint) is loaded, so the next request loads one, perhaps by swapping another out. Only backends that report what they have loaded (llama-swap, the llama.cpp router) go cold; a single-model llama.cpp server never does.
  - **Warming**: the backend is starting up.
  - **Offline**: failing health checks, or a connection to it failed and no health check has passed since.
  - **Unknown**, **Rate limited**, **Config error**: the matching health status.

## Configuration

See [Request Queue](../configuration/reference.md#request-queue) in the configuration reference.
