package balancer

import (
	"context"
	"testing"

	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
)

// kindSlots is modelSlots that also names the backend kind, as SlotDiscoverer does.
type kindSlots struct {
	kind string
	modelSlots
}

func (k kindSlots) BackendKind(*domain.Endpoint) string { return k.kind }

// batchCtx is a request for model carrying an embeddings batch of n inputs.
func batchCtx(model string, n int) context.Context {
	return context.WithValue(modelCtx(model), constants.ContextInputCountKey, n)
}

func batchQueue(t *testing.T, res SlotResolver) *QueueWrapper {
	t.Helper()
	q := NewQueueWrapper(NewRoundRobinSelector(NewTestStatsCollector()), defaultQueueConfig(), res)
	t.Cleanup(q.Stop)
	return q
}

func TestQueue_BatchTakesEverySlotOnLlamaCpp(t *testing.T) {
	q := batchQueue(t, kindSlots{kind: backendLlamaCpp, modelSlots: modelSlots{endpoint: 4}})
	node := makeEndpoint("embed", "http://embed:8080")
	eps := []*domain.Endpoint{node}

	if _, err := q.Select(batchCtx("nomic", 265), eps); err != nil {
		t.Fatal(err)
	}
	// /slots reports all four busy: every one of them is ours.
	q.ObserveBusy(node, BackendBusy{Valid: true, Total: 4})
	s := q.Stats().Endpoints[0]
	if s.InUse != 4 || s.External != 0 || s.Requests != 1 {
		t.Fatalf("in_use=%d external=%d requests=%d, want 4/0/1", s.InUse, s.External, s.Requests)
	}

	selectAsync(modelCtx("nomic"), q, eps)
	waitForDepth(t, q, 1)
}

func TestQueue_SmallBatchLeavesRoom(t *testing.T) {
	q := batchQueue(t, kindSlots{kind: backendLlamaCpp, modelSlots: modelSlots{endpoint: 4}})
	eps := []*domain.Endpoint{makeEndpoint("embed", "http://embed:8080")}

	if _, err := q.Select(batchCtx("nomic", 2), eps); err != nil {
		t.Fatal(err)
	}
	if s := q.Stats().Endpoints[0]; s.InUse != 2 {
		t.Fatalf("in_use=%d, want 2", s.InUse)
	}
	if _, err := q.Select(modelCtx("nomic"), eps); err != nil {
		t.Fatalf("a single request should fit beside a 2-input batch: %v", err)
	}
	if s := q.Stats().Endpoints[0]; s.InUse != 3 || s.Requests != 2 {
		t.Fatalf("in_use=%d requests=%d, want 3/2", s.InUse, s.Requests)
	}
}

func TestQueue_BatchNeedsOnlyOneFreeSlot(t *testing.T) {
	q := batchQueue(t, kindSlots{kind: backendLlamaCpp, modelSlots: modelSlots{endpoint: 4}})
	eps := []*domain.Endpoint{makeEndpoint("embed", "http://embed:8080")}

	for range 3 {
		if _, err := q.Select(modelCtx("nomic"), eps); err != nil {
			t.Fatal(err)
		}
	}
	// Waiting for four free slots would starve a batch behind single requests.
	if _, err := q.Select(batchCtx("nomic", 100), eps); err != nil {
		t.Fatalf("batch should be admitted with one free slot: %v", err)
	}
	if s := q.Stats().Endpoints[0]; s.Requests != 4 {
		t.Fatalf("requests=%d, want 4", s.Requests)
	}
}

func TestQueue_BatchReleaseFreesItsWeight(t *testing.T) {
	q := batchQueue(t, kindSlots{kind: backendLlamaCpp, modelSlots: modelSlots{endpoint: 4, models: map[string]int{"nomic": 4}}})
	eps := []*domain.Endpoint{makeEndpoint("embed", "http://embed:8080")}

	got, err := q.Select(batchCtx("nomic", 9), eps)
	if err != nil {
		t.Fatal(err)
	}
	if s := q.Stats().Endpoints[0]; s.InUse != 4 || s.Models[0].InUse != 4 {
		t.Fatalf("in_use=%d model in_use=%d, want 4/4", s.InUse, s.Models[0].InUse)
	}
	ch := selectAsync(modelCtx("nomic"), q, eps)
	waitForDepth(t, q, 1)

	q.DecrementConnections(got)
	r := mustReceive(t, ch)
	if r.err != nil {
		t.Fatalf("waiter: %v", r.err)
	}
	q.DecrementConnections(r.endpoint)
	s := q.Stats().Endpoints[0]
	if s.InUse != 0 || s.Requests != 0 || len(s.Models) != 1 || s.Models[0].InUse != 0 {
		t.Fatalf("after release: %+v", s)
	}
}

func TestQueue_LlamaSwapFeedCountsRequests(t *testing.T) {
	q := batchQueue(t, kindSlots{kind: backendLlamaSwap, modelSlots: modelSlots{
		endpoint: 4, models: map[string]int{"nomic": 4},
		loaded: map[string][]string{"http://taki:8080": {"nomic"}},
	}})
	node := makeEndpoint("taki", "http://taki:8080")

	if _, err := q.Select(batchCtx("nomic", 64), []*domain.Endpoint{node}); err != nil {
		t.Fatal(err)
	}
	// llama-swap's inflight feed lists requests, not slots: one, and it is ours.
	q.ObserveBusy(node, BackendBusy{Valid: true, Total: 1, Models: map[string]int{"nomic": 1}, Unit: busyUnitRequests})
	s := q.Stats().Endpoints[0]
	if s.InUse != 4 || s.External != 0 || s.Models[0].External != 0 {
		t.Fatalf("in_use=%d external=%d model external=%d, want 4/0/0", s.InUse, s.External, s.Models[0].External)
	}

	// A second request from someone else shows up as one outside request.
	q.ObserveBusy(node, BackendBusy{Valid: true, Total: 2, Models: map[string]int{"nomic": 2}, Unit: busyUnitRequests})
	if s := q.Stats().Endpoints[0]; s.External != 1 || s.Models[0].External != 1 {
		t.Fatalf("external=%d model external=%d, want 1/1", s.External, s.Models[0].External)
	}
}

func TestQueue_BatchWeighsOneOnOtherBackends(t *testing.T) {
	for name, res := range map[string]SlotResolver{
		"no kind (TEI, vLLM)": kindSlots{modelSlots: modelSlots{endpoint: 4}},
		"static resolver":     nil,
	} {
		t.Run(name, func(t *testing.T) {
			cfg := defaultQueueConfig()
			cfg.DefaultSlots = 4
			q := NewQueueWrapper(NewRoundRobinSelector(NewTestStatsCollector()), cfg, res)
			t.Cleanup(q.Stop)
			eps := []*domain.Endpoint{makeEndpoint("tei", "http://tei:80")}

			if _, err := q.Select(batchCtx("bge", 50), eps); err != nil {
				t.Fatal(err)
			}
			if s := q.Stats().Endpoints[0]; s.InUse != 1 || s.Requests != 1 {
				t.Fatalf("in_use=%d requests=%d, want 1/1", s.InUse, s.Requests)
			}
		})
	}
}

func TestSlotDiscoverer_BackendKind(t *testing.T) {
	d := NewSlotDiscoverer(nil, 1, 0, nil)
	ep := makeEndpoint("embed", "http://embed:8080")
	if k := d.BackendKind(ep); k != "" {
		t.Fatalf("undiscovered kind = %q", k)
	}
	d.discovered[ep.URLString] = discoveredSlots{kind: backendLlamaCpp, total: 4}
	if k := d.BackendKind(ep); k != backendLlamaCpp {
		t.Fatalf("kind = %q, want %q", k, backendLlamaCpp)
	}
}
