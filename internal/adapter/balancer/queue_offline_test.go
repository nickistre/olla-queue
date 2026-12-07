package balancer

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
)

// fillSlots takes the one default slot on each endpoint.
func fillSlots(t *testing.T, q *QueueWrapper, eps ...*domain.Endpoint) {
	t.Helper()
	for _, ep := range eps {
		if _, err := q.Select(t.Context(), []*domain.Endpoint{ep}); err != nil {
			t.Fatal(err)
		}
	}
}

func refreshCtx(fn domain.QueueRefresher) context.Context {
	return context.WithValue(context.Background(), constants.ContextQueueRefreshKey, fn)
}

func expectQueued(t *testing.T, ch <-chan queueResult) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("expected the request to stay queued, got %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
}

// A waiter's endpoint copies still say healthy after the node dies; the
// health checker's report must win, or a freed slot on the dead node would
// draw the waiter onto it.
func TestQueue_DownEndpointIsNotHandedToWaiters(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	b := makeEndpoint("b", "http://b:1")
	fillSlots(t, q, a, b)

	ch := selectAsync(t.Context(), q, []*domain.Endpoint{a, b})
	waitForDepth(t, q, 1)

	q.PurgeDeadEndpoints([]*domain.Endpoint{b}) // a went offline
	q.DecrementConnections(a)                   // its in-flight request failed
	expectQueued(t, ch)

	q.DecrementConnections(b)
	if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != b.URLString {
		t.Fatalf("want dispatch to b, got %+v", r)
	}
}

func TestQueue_EndpointRecoveredMakesItUsableAgain(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	b := makeEndpoint("b", "http://b:1")
	fillSlots(t, q, a, b)

	ch := selectAsync(t.Context(), q, []*domain.Endpoint{a, b})
	waitForDepth(t, q, 1)
	q.PurgeDeadEndpoints([]*domain.Endpoint{b})
	q.DecrementConnections(a)
	expectQueued(t, ch)

	q.EndpointRecovered(a)
	if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != a.URLString {
		t.Fatalf("want dispatch to recovered a, got %+v", r)
	}
}

// A copy taken after the node was marked down, showing it routable, means the
// health checker saw it recover even if no recovery hook fired.
func TestQueue_FreshRoutableCopyClearsDown(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	fillSlots(t, q, a)
	q.DecrementConnections(a)
	q.PurgeDeadEndpoints(nil)

	stale := makeEndpoint("a", "http://a:1")
	if _, err := q.Select(t.Context(), []*domain.Endpoint{stale}); err == nil {
		t.Fatal("a stale copy of a down endpoint should not get a slot")
	}

	fresh := makeEndpoint("a", "http://a:1")
	fresh.LastChecked = time.Now().Add(time.Second)
	ep, err := q.Select(t.Context(), []*domain.Endpoint{fresh})
	if err != nil || ep.URLString != a.URLString {
		t.Fatalf("fresh copy should be used: %v %v", ep, err)
	}
}

// A node that was offline when the request arrived is not among its
// candidates; on recovery the request looks its endpoints up again.
func TestQueue_RecoveryAddsEndpointMissingFromCandidates(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	b := makeEndpoint("b", "http://b:1")
	fillSlots(t, q, a)

	calls := make(chan struct{}, 4)
	refresh := func(context.Context) []*domain.Endpoint {
		calls <- struct{}{}
		return []*domain.Endpoint{makeEndpoint("a", "http://a:1"), makeEndpoint("b", "http://b:1")}
	}
	ch := selectAsync(refreshCtx(refresh), q, []*domain.Endpoint{a})
	waitForDepth(t, q, 1)

	q.EndpointRecovered(b)
	if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != b.URLString {
		t.Fatalf("want dispatch to recovered b, got %+v", r)
	}
	if len(calls) != 1 {
		t.Fatalf("refresher ran %d times, want 1", len(calls))
	}
}

// The handler may have shaped the request for the backend types it chose
// (passthrough, path rewrites), so a recovered node of another type is not
// taken.
func TestQueue_RecoveryIgnoresOtherBackendTypes(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	a.Type = "llamacpp"
	fillSlots(t, q, a)

	refresh := func(context.Context) []*domain.Endpoint {
		b := makeEndpoint("b", "http://b:1")
		b.Type = "ollama"
		return []*domain.Endpoint{b}
	}
	ch := selectAsync(refreshCtx(refresh), q, []*domain.Endpoint{a})
	waitForDepth(t, q, 1)

	q.EndpointRecovered(makeEndpoint("b", "http://b:1"))
	expectQueued(t, ch)
	if got := q.Stats().Waiting[0].Candidates; got != 1 {
		t.Fatalf("candidates = %d, want 1", got)
	}
}

// A waiter that already lists the recovered node needs no lookup.
func TestQueue_RecoverySkipsRefreshWhenAlreadyCandidate(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	fillSlots(t, q, a)

	calls := make(chan struct{}, 4)
	refresh := func(context.Context) []*domain.Endpoint {
		calls <- struct{}{}
		return nil
	}
	ch := selectAsync(refreshCtx(refresh), q, []*domain.Endpoint{a})
	waitForDepth(t, q, 1)

	q.EndpointRecovered(a)
	expectQueued(t, ch)
	if len(calls) != 0 {
		t.Fatalf("refresher ran %d times, want 0", len(calls))
	}
}

// The retry handler reports a failed connection before it releases the slot,
// so the freed slot doesn't go to a waiter that would hit the same backend.
func TestQueue_FailedConnectionSlotIsNotHandedOn(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	b := makeEndpoint("b", "http://b:1")
	fillSlots(t, q, a, b)

	ch := selectAsync(t.Context(), q, []*domain.Endpoint{a, b})
	waitForDepth(t, q, 1)

	q.EndpointFailed(a)
	q.DecrementConnections(a)
	expectQueued(t, ch)

	q.EndpointRecovered(a)
	if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != a.URLString {
		t.Fatalf("want dispatch to a once recovered, got %+v", r)
	}
}

// The dashboard lays models out under their group and shows a group with
// nothing loaded as cold, and an endpoint the queue holds as down as offline.
func TestQueue_StatsReportGroupsStateAndDown(t *testing.T) {
	node := makeEndpoint("taki", "http://taki:1")
	node.SlotGroups = []domain.SlotGroup{
		{Name: "taki-embeddings", Models: []string{"nomic*"}},
		{Name: "taki-gpu", Models: []string{"qwen*"}},
	}
	res := modelSlots{
		endpoint: 5,
		models:   map[string]int{"nomic-embed": 4, "llama": 1},
		loaded:   map[string][]string{"http://taki:1": {"nomic-embed", "llama"}},
	}
	q := NewQueueWrapper(NewRoundRobinSelector(NewTestStatsCollector()), defaultQueueConfig(), res)
	t.Cleanup(q.Stop)
	if _, err := q.Select(modelCtx("nomic-embed"), []*domain.Endpoint{node}); err != nil {
		t.Fatal(err)
	}

	ep := q.Stats().Endpoints[0]
	if ep.Health != "healthy" || ep.Down {
		t.Fatalf("health %q down %v", ep.Health, ep.Down)
	}
	groups := map[string]string{}
	for _, g := range ep.Groups {
		groups[g.Name] = g.State
	}
	if groups["taki-embeddings"] != GroupStateLoaded || groups["taki-gpu"] != GroupStateCold {
		t.Fatalf("group states = %v", groups)
	}
	modelGroups := map[string]string{}
	for _, m := range ep.Models {
		modelGroups[m.Model] = m.Group
	}
	if modelGroups["nomic-embed"] != "taki-embeddings" || modelGroups["llama"] != "" {
		t.Fatalf("model groups = %v", modelGroups)
	}

	q.EndpointFailed(node)
	if !q.Stats().Endpoints[0].Down {
		t.Fatal("endpoint should report down after a failed connection")
	}
}

// An endpoint without slot groups reports whether anything on it is loaded,
// so the dashboard can show a llama-swap node whose model unloaded as cold.
// A single-model llama.cpp server is always loaded; a backend that doesn't
// track loading (or isn't discovered) stays unknown.
func TestQueue_StatsReportEndpointState(t *testing.T) {
	swapWarm := makeEndpoint("swap-warm", "http://swap-warm:1")
	swapCold := makeEndpoint("swap-cold", "http://swap-cold:1")
	bare := makeEndpoint("bare", "http://bare:1")
	hosted := makeEndpoint("hosted", "http://hosted:1")

	d := NewSlotDiscoverer(nil, 1, 0, nil)
	d.discovered[swapWarm.URLString] = discoveredSlots{kind: backendLlamaSwap, total: 1, models: map[string]int{"qwen": 1}}
	d.discovered[swapCold.URLString] = discoveredSlots{kind: backendLlamaSwap}
	d.discovered[bare.URLString] = discoveredSlots{kind: backendLlamaCpp, total: 4}

	q := NewQueueWrapper(NewRoundRobinSelector(NewTestStatsCollector()), defaultQueueConfig(), d)
	t.Cleanup(q.Stop)
	q.SetEndpointLister(func(context.Context) ([]*domain.Endpoint, error) {
		return []*domain.Endpoint{swapWarm, swapCold, bare, hosted}, nil
	})

	got := map[string]string{}
	for _, ep := range q.Stats().Endpoints {
		got[ep.Name] = ep.State
	}
	want := map[string]string{
		"swap-warm": GroupStateLoaded,
		"swap-cold": GroupStateCold,
		"bare":      GroupStateLoaded,
		"hosted":    GroupStateUnknown,
	}
	if !maps.Equal(got, want) {
		t.Fatalf("endpoint states = %v, want %v", got, want)
	}
}

// A node that was up all along but only now serves the model (discovery just
// registered it) is picked up by requests already waiting.
func TestQueue_ModelsUpdatedAddsEndpointToWaiters(t *testing.T) {
	q := makeQueue(t, defaultQueueConfig())
	a := makeEndpoint("a", "http://a:1")
	b := makeEndpoint("b", "http://b:1")
	fillSlots(t, q, a)

	refresh := func(context.Context) []*domain.Endpoint {
		return []*domain.Endpoint{makeEndpoint("a", "http://a:1"), makeEndpoint("b", "http://b:1")}
	}
	ch := selectAsync(refreshCtx(refresh), q, []*domain.Endpoint{a})
	waitForDepth(t, q, 1)

	q.EndpointModelsUpdated(b)
	if r := mustReceive(t, ch); r.err != nil || r.endpoint.URLString != b.URLString {
		t.Fatalf("want dispatch to b after its models were discovered, got %+v", r)
	}
}
