package balancer

import (
	"context"
	"testing"
	"time"

	"github.com/thushan/olla/internal/config"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
)

// tieredFleet is a fast node with no delay, a slower local node that only
// takes spill after spill, and a paid overflow after paid.
func tieredFleet(spill, paid time.Duration) (fast, slow, overflow *domain.Endpoint, eps []*domain.Endpoint) {
	fast = makeEndpoint("taki", "http://taki:1")
	slow = makeEndpoint("nagi", "http://nagi:1")
	slow.QueueAfter = spill
	overflow = makeEndpoint("openrouter", "http://openrouter:1")
	overflow.QueueAfter = paid
	return fast, slow, overflow, []*domain.Endpoint{fast, slow, overflow}
}

// warmOn is a resolver where model is loaded on warm and every other local
// node has something else loaded, so model would be a cold swap there. The
// overflow endpoint reports nothing (unknown), like a hosted API.
func warmOn(model string, warm []*domain.Endpoint, cold ...*domain.Endpoint) modelSlots {
	loaded := make(map[string][]string)
	for _, ep := range warm {
		loaded[ep.URLString] = []string{model}
	}
	for _, ep := range cold {
		loaded[ep.URLString] = []string{"other"}
	}
	return modelSlots{endpoint: 1, loaded: loaded}
}

func tieredQueue(t *testing.T, cfg config.QueueConfig, res SlotResolver) *QueueWrapper {
	t.Helper()
	q := NewQueueWrapper(NewRoundRobinSelector(NewTestStatsCollector()), cfg, res)
	t.Cleanup(q.Stop)
	return q
}

func pinnedModelCtx(key, model string) context.Context {
	return context.WithValue(stickyCtx(key, model), constants.ContextModelKey, model)
}

func TestQueue_TierWaiverKeepsLongerDelays(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)

	// The fast node is down: the slow node's delay is waived...
	q.EndpointFailed(fast)
	first, err := q.Select(t.Context(), eps)
	if err != nil || first.URLString != slow.URLString {
		t.Fatalf("with the fast node down the slow one should take requests at once: %v %v", first, err)
	}
	// ...but the paid overflow keeps its own, so a second request waits for
	// the slow node rather than spilling to paid straight away.
	ch := selectAsync(t.Context(), q, eps)
	waitForDepth(t, q, 1)
	assertWaiting(t, ch, "request behind the busy slow node")
	q.DecrementConnections(first)
	if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != slow.URLString {
		t.Fatalf("should get the slow node once it frees: %+v", r)
	}
}

func TestQueue_BothLocalTiersDownOverflowsAtOnce(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	fast, slow, overflow, eps := tieredFleet(time.Minute, 2*time.Minute)
	q.EndpointFailed(fast)
	q.EndpointFailed(slow)
	if ep, err := q.Select(t.Context(), eps); err != nil || ep.URLString != overflow.URLString {
		t.Fatalf("with every local tier down the overflow should take requests at once: %v %v", ep, err)
	}
}

func TestQueue_LowestTierWinsAmongFree(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	fast, slow, overflow, eps := tieredFleet(time.Second, 2*time.Second)
	fillSlots(t, q, fast)

	// Old enough for both delayed tiers: the slow local node beats paid.
	if ep, err := q.Select(agedCtx(time.Minute), eps); err != nil || ep.URLString != slow.URLString {
		t.Fatalf("slow local tier should win over paid: %v %v", ep, err)
	}
	if ep, err := q.Select(agedCtx(time.Minute), eps); err != nil || ep.URLString != overflow.URLString {
		t.Fatalf("with both local tiers full, paid next: %v %v", ep, err)
	}
}

func TestQueue_SkipPinnedTakesDelayedEndpointAtOnce(t *testing.T) {
	for _, skip := range []bool{true, false} {
		q := makeQueue(t, defaultQueueConfig())
		fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)
		slow.QueueAfterSkipPinned = skip
		// Hold off (0): the pin peek must still drive the skip.
		q.SetStickyHold(pins{"conv-1": slow.URLString}.peek, 0)
		fillSlots(t, q, fast)

		ch := selectAsync(stickyCtx("conv-1", ""), q, eps)
		if !skip {
			waitForDepth(t, q, 1)
			assertWaiting(t, ch, "pinned request without queue_after_skip_pinned")
			continue
		}
		if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != slow.URLString {
			t.Fatalf("pinned request should go to its delayed endpoint at once: %+v", r)
		}
		// An unpinned request still waits out the delay.
		other := selectAsync(stickyCtx("conv-2", ""), q, eps)
		waitForDepth(t, q, 1)
		assertWaiting(t, other, "unpinned request")
	}
}

func TestQueue_WarmSpillTierBeatsColdFastTier(t *testing.T) {
	fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)
	cfg := defaultQueueConfig()
	cfg.ColdSwapAfter = time.Minute
	q := tieredQueue(t, cfg, warmOn("qwen4", []*domain.Endpoint{slow}, fast))

	// The fast node would have to swap qwen4 in: the warm slow node's delay
	// is waived, so it takes the request with no wait.
	if ep, err := q.Select(modelCtx("qwen4"), eps); err != nil || ep.URLString != slow.URLString {
		t.Fatalf("warm slow node should win at once: %v %v", ep, err)
	}
}

func TestQueue_ColdSwapAfterThenFastNode(t *testing.T) {
	fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)
	cfg := defaultQueueConfig()
	cfg.ColdSwapAfter = 60 * time.Millisecond
	q := tieredQueue(t, cfg, warmOn("qwen4", []*domain.Endpoint{slow}, fast))
	if _, err := q.Select(modelCtx("qwen4"), []*domain.Endpoint{slow}); err != nil {
		t.Fatal(err)
	}

	// The warm node stays busy: after cold_swap_after the request swaps the
	// fast node rather than waiting on, and never goes to paid.
	start := time.Now()
	r := mustReceive(t, selectAsync(modelCtx("qwen4"), q, eps))
	if r.err != nil || r.endpoint.URLString != fast.URLString {
		t.Fatalf("should take the cold fast node after cold_swap_after: %+v", r)
	}
	if waited := time.Since(start); waited < 50*time.Millisecond {
		t.Fatalf("forced the swap after %s, before cold_swap_after", waited)
	}
}

func TestQueue_ColdSwapAfterWarmNodeFreesFirst(t *testing.T) {
	fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)
	cfg := defaultQueueConfig()
	cfg.ColdSwapAfter = time.Minute
	q := tieredQueue(t, cfg, warmOn("qwen4", []*domain.Endpoint{slow}, fast))
	busy, err := q.Select(modelCtx("qwen4"), []*domain.Endpoint{slow})
	if err != nil {
		t.Fatal(err)
	}
	ch := selectAsync(modelCtx("qwen4"), q, eps)
	waitForDepth(t, q, 1)
	assertWaiting(t, ch, "request inside cold_swap_after")
	q.DecrementConnections(busy)
	if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != slow.URLString {
		t.Fatalf("should get the warm node when it frees: %+v", r)
	}
}

func TestQueue_PinnedHoldOutlastsColdSwapAfter(t *testing.T) {
	fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)
	slow.QueueAfterSkipPinned = true
	cfg := defaultQueueConfig()
	cfg.ColdSwapAfter = 30 * time.Millisecond
	q := tieredQueue(t, cfg, warmOn("qwen4", []*domain.Endpoint{slow}, fast))
	q.SetStickyHold(pins{"conv-1": slow.URLString}.peek, 150*time.Millisecond)
	if _, err := q.Select(modelCtx("qwen4"), []*domain.Endpoint{slow}); err != nil {
		t.Fatal(err)
	}

	// Pinned to the busy warm node: the pin's hold, not cold_swap_after,
	// decides when it may move to the cold fast node.
	start := time.Now()
	r := mustReceive(t, selectAsync(pinnedModelCtx("conv-1", "qwen4"), q, eps))
	if r.err != nil || r.endpoint.URLString != fast.URLString {
		t.Fatalf("after the hold the pinned request should take the fast node: %+v", r)
	}
	if waited := time.Since(start); waited < 140*time.Millisecond {
		t.Fatalf("moved after %s, before the 150ms hold lapsed", waited)
	}
}

func TestQueue_ColdSwapAfterOffKeepsFastTierFirst(t *testing.T) {
	fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)
	q := tieredQueue(t, defaultQueueConfig(), warmOn("qwen4", []*domain.Endpoint{slow}, fast))
	if ep, err := q.Select(modelCtx("qwen4"), eps); err != nil || ep.URLString != fast.URLString {
		t.Fatalf("with cold_swap_after off the fast node is used even cold: %v %v", ep, err)
	}
}

func TestQueue_ColdEverywhereKeepsFastTierFirst(t *testing.T) {
	fast, slow, _, eps := tieredFleet(time.Minute, 2*time.Minute)
	cfg := defaultQueueConfig()
	cfg.ColdSwapAfter = time.Minute
	q := tieredQueue(t, cfg, warmOn("qwen4", nil, fast, slow))
	if ep, err := q.Select(modelCtx("qwen4"), eps); err != nil || ep.URLString != fast.URLString {
		t.Fatalf("with no node warm the fast node loads it: %v %v", ep, err)
	}
}
