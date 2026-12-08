package registry

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/unifier"
	"github.com/thushan/olla/internal/core/domain"
)

// The unifier's own store answers alias lookups once the direct ID lookup misses, so
// removing an endpoint has to clear it there too or a removed host keeps being offered.
func TestUnifiedRegistry_RemoveEndpointForgetsItInAliasResolution(t *testing.T) {
	t.Parallel()

	t.Run("sole host", func(t *testing.T) {
		t.Parallel()
		// The subtest owns its context: it is cancelled when the subtest, not the parent, ends.
		ctx := t.Context()
		r := NewUnifiedMemoryModelRegistry(createTestLogger(), nil, nil, nil)
		require.NoError(t, r.RegisterModelsWithEndpoint(ctx, raceEndpoint("a", "http://a:11434"),
			[]*domain.ModelInfo{raceModel("solo:1b", "sha-solo")}))
		r.WaitForUnification()

		before, err := r.GetUnifiedModel(ctx, "solo:1b")
		require.NoError(t, err)
		require.Len(t, before.SourceEndpoints, 1)

		require.NoError(t, r.RemoveEndpoint(ctx, "http://a:11434"))

		if m, err := r.GetUnifiedModel(ctx, "solo:1b"); err == nil {
			t.Errorf("model must be gone, still resolves with endpoints %v", m.SourceEndpoints)
		}
		eps, _ := r.GetEndpointsForModel(ctx, "solo:1b")
		assert.Empty(t, eps, "a removed endpoint must not be offered")
	})

	t.Run("one of two hosts", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		r := NewUnifiedMemoryModelRegistry(createTestLogger(), nil, nil, nil)
		seedTwoEndpoints(t, r)

		require.NoError(t, r.RemoveEndpoint(ctx, "http://a:11434"))

		for _, name := range []string{"llama3:8b", "llama3-8b-b"} {
			m, err := r.GetUnifiedModel(ctx, name)
			require.NoError(t, err, name)
			urls := make([]string, 0, len(m.SourceEndpoints))
			for _, s := range m.SourceEndpoints {
				urls = append(urls, s.EndpointURL)
			}
			assert.Equal(t, []string{"http://b:11434"}, urls, "%s must list only the surviving endpoint", name)

			eps, err := r.GetEndpointsForModel(ctx, name)
			require.NoError(t, err, name)
			assert.Equal(t, []string{"http://b:11434"}, eps, "GetEndpointsForModel(%s)", name)
		}
	})
}

func seedLifecycleRegistry(t *testing.T) (*LifecycleUnifiedRegistry, *unifier.LifecycleUnifier) {
	t.Helper()
	// Stop runs from Cleanup, after t.Context() is cancelled, so the context must outlive the test.
	ctx := context.WithoutCancel(t.Context())
	r := NewLifecycleUnifiedRegistry(createTestLogger(), unifier.DefaultConfig())
	require.NoError(t, r.Start(ctx))
	t.Cleanup(func() { _ = r.Stop(ctx) })

	require.NoError(t, r.RegisterModelsWithEndpoint(ctx, raceEndpoint("a", "http://a:11434"),
		[]*domain.ModelInfo{raceModel("solo:1b", "sha-solo")}))
	r.WaitForUnification()

	lu, ok := r.unifier.(*unifier.LifecycleUnifier)
	require.True(t, ok)
	return r, lu
}

func TestLifecycleUnifiedRegistry_RegisterThenRemoveRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r, _ := seedLifecycleRegistry(t)

	_, err := r.GetUnifiedModel(ctx, "solo:1b")
	require.NoError(t, err)

	require.NoError(t, r.RemoveEndpoint(ctx, "http://a:11434"))
	_, err = r.GetUnifiedModel(ctx, "solo:1b")
	assert.Error(t, err)
}

// A cancelled removal is refused by the base registry, so the lifecycle unifier
// must not have been wiped ahead of it.
func TestLifecycleUnifiedRegistry_RemoveEndpointCancelledKeepsState(t *testing.T) {
	t.Parallel()
	r, lu := seedLifecycleRegistry(t)

	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Error(t, r.RemoveEndpoint(cctx, "http://a:11434"))

	ctx := t.Context()
	assert.Equal(t, 1, r.endpoints.Size(), "endpoint must still be registered")
	m, err := r.GetUnifiedModel(ctx, "solo:1b")
	require.NoError(t, err, "alias or unified lookup must still resolve")
	assert.NotEmpty(t, m.SourceEndpoints)

	all, err := lu.GetAllModels(ctx)
	require.NoError(t, err)
	assert.Len(t, all, 1, "lifecycle catalogue must still hold the model")
}

func TestLifecycleUnifiedRegistry_RemoveEndpointCleansLifecycleUnifier(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r, lu := seedLifecycleRegistry(t)
	require.NotNil(t, lu.GetEndpointState("http://a:11434"))

	require.NoError(t, r.RemoveEndpoint(ctx, "http://a:11434"))

	_, err := r.GetUnifiedModel(ctx, "solo:1b")
	assert.Error(t, err, "unified lookup must fail")
	all, err := lu.GetAllModels(ctx)
	require.NoError(t, err)
	assert.Empty(t, all, "lifecycle catalogue must be empty")
	assert.Nil(t, lu.GetEndpointState("http://a:11434"))
}

func renameEndpoint(name, raw string) *domain.Endpoint {
	ep := raceEndpoint(name, raw)
	// llama-swap style: no digests and no Ollama default-tag rules
	ep.Type = "openai-compatible"
	return ep
}

func registerNames(t *testing.T, r *UnifiedMemoryModelRegistry, ep *domain.Endpoint, names ...string) {
	t.Helper()
	models := make([]*domain.ModelInfo, 0, len(names))
	for _, n := range names {
		models = append(models, &domain.ModelInfo{Name: n})
	}
	require.NoError(t, r.RegisterModelsWithEndpoint(t.Context(), ep, models))
	r.WaitForUnification()
}

// A refresh that no longer lists a model must drop the endpoint from it, as
// RemoveEndpoint would. Otherwise a model renamed upstream keeps resolving to the
// endpoint under its old name for as long as Olla runs.
func TestUnifiedRegistry_RefreshDropsModelsNoLongerReported(t *testing.T) {
	t.Parallel()

	t.Run("sole host", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		r := NewUnifiedMemoryModelRegistry(createTestLogger(), nil, nil, nil)
		a := renameEndpoint("a", "http://a:8080")
		registerNames(t, r, a, "short-model")
		_, err := r.GetUnifiedModel(ctx, "short-model")
		require.NoError(t, err)

		registerNames(t, r, a, "org/long-model")

		if m, err := r.GetUnifiedModel(ctx, "short-model"); err == nil {
			t.Errorf("renamed model must be gone, still resolves with endpoints %v", m.SourceEndpoints)
		}
		eps, _ := r.GetEndpointsForModel(ctx, "short-model")
		assert.Empty(t, eps, "the old name must not be offered")
		eps, err = r.GetEndpointsForModel(ctx, "org/long-model")
		require.NoError(t, err)
		assert.Equal(t, []string{"http://a:8080"}, eps)
	})

	t.Run("one of two hosts", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		r := NewUnifiedMemoryModelRegistry(createTestLogger(), nil, nil, nil)
		a := renameEndpoint("a", "http://a:8080")
		b := renameEndpoint("b", "http://b:8080")
		registerNames(t, r, a, "shared-model")
		registerNames(t, r, b, "shared-model")

		registerNames(t, r, a, "other-model")

		m, err := r.GetUnifiedModel(ctx, "shared-model")
		require.NoError(t, err)
		urls := make([]string, 0, len(m.SourceEndpoints))
		for _, s := range m.SourceEndpoints {
			urls = append(urls, s.EndpointURL)
		}
		assert.Equal(t, []string{"http://b:8080"}, urls)
		eps, err := r.GetEndpointsForModel(ctx, "shared-model")
		require.NoError(t, err)
		assert.Equal(t, []string{"http://b:8080"}, eps)
	})

	// The case that split one model into two on the queue dashboard: with the old
	// name first in the alias, a stale entry won the per-endpoint target, so the
	// renamed host was sent (and counted under) a name it no longer lists.
	t.Run("alias follows the rename", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		r := NewUnifiedMemoryModelRegistry(createTestLogger(), nil, nil, nil)
		a := renameEndpoint("a", "http://a:8080")
		b := renameEndpoint("b", "http://b:8080")
		registerNames(t, r, a, "short-model")
		registerNames(t, r, b, "org/long-model")

		aliases := NewAliasResolver(map[string][]string{
			"short-model": {"short-model", "org/long-model"},
		}, createTestLogger())
		before, err := aliases.ResolveEndpoints(ctx, "short-model", r)
		require.NoError(t, err)
		require.Equal(t, "short-model", before["http://a:8080"])

		registerNames(t, r, a, "org/long-model")

		after, err := aliases.ResolveEndpoints(ctx, "short-model", r)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			"http://a:8080": "org/long-model",
			"http://b:8080": "org/long-model",
		}, after)
	})

	// Each registration unifies in its own goroutine. An older list that loses the
	// race must not drop what the newer one reported.
	t.Run("older list applied late is ignored", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		r := NewUnifiedMemoryModelRegistry(createTestLogger(), nil, nil, nil)
		a := renameEndpoint("a", "http://a:8080")
		r.RegisterEndpoint(a)

		r.unifyModelsAsync(ctx, a.URLString, []*domain.ModelInfo{{Name: "new-model"}}, 2)
		r.unifyModelsAsync(ctx, a.URLString, []*domain.ModelInfo{}, 1)

		eps, err := r.GetEndpointsForModel(ctx, "new-model")
		require.NoError(t, err)
		assert.Equal(t, []string{"http://a:8080"}, eps)
	})
}
