package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/inspector"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
)

func TestPrepareProxyContext_InjectsAliasMapWhenPresent(t *testing.T) {
	t.Parallel()

	app := &Application{}

	profile := domain.NewRequestProfile("/v1/messages")
	aliasMap := map[string]string{
		"http://ollama:11434":  "gpt-oss:120b",
		"http://lmstudio:1234": "gpt-oss-120b-MLX",
	}
	profile.SetInspectionMeta(constants.InspectionMetaModelAliasMapKey, aliasMap)
	profile.RoutingDecision = &domain.ModelRoutingDecision{
		Strategy: "alias",
		Action:   "routed",
	}

	pr := &proxyRequest{
		model:   "gpt-oss-120b",
		profile: profile,
		stats:   &ports.RequestStats{},
	}

	r := httptest.NewRequest("POST", "/v1/messages", nil)
	ctx := t.Context()

	_, r = app.prepareProxyContext(ctx, r, pr)

	// Alias map should be retrievable from the resulting context
	rawMap := r.Context().Value(constants.ContextModelAliasMapKey)
	require.NotNil(t, rawMap, "alias rewrite map should be present in context")

	resultMap, ok := rawMap.(map[string]string)
	require.True(t, ok, "context value should be map[string]string")

	assert.Equal(t, "gpt-oss:120b", resultMap["http://ollama:11434"])
	assert.Equal(t, "gpt-oss-120b-MLX", resultMap["http://lmstudio:1234"])

	// Routing decision should also be propagated to stats
	assert.Equal(t, "alias", pr.stats.RoutingDecision.Strategy)
}

func TestPrepareProxyContext_NoAliasMapWhenNoneStored(t *testing.T) {
	t.Parallel()

	app := &Application{}

	// Standard request — no alias resolved, so no alias map in profile
	profile := domain.NewRequestProfile("/v1/messages")

	pr := &proxyRequest{
		model:   "llama3.1:8b",
		profile: profile,
		stats:   &ports.RequestStats{},
	}

	r := httptest.NewRequest("POST", "/v1/messages", nil)
	ctx := t.Context()

	_, r = app.prepareProxyContext(ctx, r, pr)

	// No alias map should be in context for non-alias requests
	rawMap := r.Context().Value(constants.ContextModelAliasMapKey)
	assert.Nil(t, rawMap, "alias rewrite map should not be present for non-alias requests")

	// Model should still be set in context
	assert.Equal(t, "llama3.1:8b", r.Context().Value(constants.ContextModelKey))
}

func TestPrepareProxyContext_InputCount(t *testing.T) {
	t.Parallel()

	app := &Application{}
	run := func(t *testing.T, body, path string, caps *domain.ModelCapabilities) any {
		t.Helper()
		profile := domain.NewRequestProfile(path)
		profile.ModelCapabilities = caps
		r := httptest.NewRequest("POST", path, strings.NewReader(body))
		r.ContentLength = int64(len(body))
		require.NoError(t, profileBody(r, profile))
		pr := &proxyRequest{model: "nomic", profile: profile, stats: &ports.RequestStats{}}
		_, r = app.prepareProxyContext(context.Background(), r, pr)
		return r.Context().Value(constants.ContextInputCountKey)
	}

	t.Run("five-input embeddings body", func(t *testing.T) {
		t.Parallel()
		got := run(t, `{"model":"nomic","input":["a","b","c","d","e"]}`, "/v1/embeddings", nil)
		assert.Equal(t, 5, got)
	})
	t.Run("single input carries nothing", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, run(t, `{"model":"nomic","input":"a"}`, "/v1/embeddings", nil))
	})
	t.Run("a rerank path is not an embeddings batch", func(t *testing.T) {
		t.Parallel()
		got := run(t, `{"model":"nomic","input":["a","b"]}`, "/rerank", &domain.ModelCapabilities{Rerank: true})
		assert.Nil(t, got)
	})
}

// profileBody runs the body inspector over r, as the inspector chain does for a proxied request.
func profileBody(r *http.Request, profile *domain.RequestProfile) error {
	bi, err := inspector.NewBodyInspector(&mockStyledLogger{})
	if err != nil {
		return err
	}
	return bi.Inspect(r.Context(), r, profile)
}

func TestPrepareProxyContext_NilProfile(t *testing.T) {
	t.Parallel()

	app := &Application{}

	pr := &proxyRequest{
		model:   "llama3.1:8b",
		profile: nil,
		stats:   &ports.RequestStats{},
	}

	r := httptest.NewRequest("POST", "/v1/messages", nil)
	ctx := t.Context()

	_, r = app.prepareProxyContext(ctx, r, pr)

	// Should not panic with nil profile and should still set the model
	rawMap := r.Context().Value(constants.ContextModelAliasMapKey)
	assert.Nil(t, rawMap, "alias rewrite map should not be present when profile is nil")

	assert.Equal(t, "llama3.1:8b", r.Context().Value(constants.ContextModelKey))
}
