package services

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/thushan/olla/internal/adapter/discovery"
	"github.com/thushan/olla/internal/adapter/factory"
	"github.com/thushan/olla/internal/adapter/health"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/adapter/registry/profile"
	"github.com/thushan/olla/internal/config"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
	"github.com/thushan/olla/internal/logger"
)

// DiscoveryService orchestrates endpoint discovery, health monitoring, and model
// cataloguing. It runs initial health checks during startup to ensure endpoints
// are validated before the proxy accepts traffic, preventing "no healthy endpoints"
// errors during the critical startup phase.
type DiscoveryService struct {
	config         *config.DiscoveryConfig
	registryConfig *config.ModelRegistryConfig
	healthChecker  *health.HTTPHealthChecker
	statsCollector ports.StatsCollector
	statsService   *StatsService
	logger         logger.StyledLogger
	modelDiscovery *discovery.ModelDiscoveryService
	registry       domain.ModelRegistry
	endpointRepo   domain.EndpointRepository
	// purgeDeadFn, when set, is called with the current routable endpoint list
	// whenever a backend transitions to unhealthy. Wired by the proxy layer so sticky
	// session entries for dead backends are evicted promptly rather than waiting for TTL.
	// Stored atomically because SetPurgeDeadEndpointsFn is called from the main goroutine
	// while the health-check goroutine may concurrently invoke the callback.
	purgeDeadFn atomic.Pointer[func([]*domain.Endpoint)]
	// recoveredFn, when set, is called after a backend recovers (and its models
	// are rediscovered), so the request queue can hand it to waiting requests.
	recoveredFn atomic.Pointer[func(*domain.Endpoint)]
	// modelsUpdatedFn, when set, is called after an endpoint's models are
	// (re)discovered, so queued requests can gain it as a candidate.
	modelsUpdatedFn atomic.Pointer[func(*domain.Endpoint)]
	// reasoningTranslation mirrors proxy.reasoning_translation; endpoints are
	// given the passthrough dialect when it is off.
	reasoningTranslation bool
}

// NewDiscoveryService creates a new discovery service
func NewDiscoveryService(
	config *config.DiscoveryConfig,
	registryConfig *config.ModelRegistryConfig,
	statsCollector ports.StatsCollector,
	logger logger.StyledLogger,
) *DiscoveryService {
	return &DiscoveryService{
		config:               config,
		registryConfig:       registryConfig,
		statsCollector:       statsCollector,
		logger:               logger,
		reasoningTranslation: true,
	}
}

// SetReasoningTranslation carries proxy.reasoning_translation into endpoint
// loading. Call before Start.
func (s *DiscoveryService) SetReasoningTranslation(enabled bool) {
	s.reasoningTranslation = enabled
}

// Name returns the service name
func (s *DiscoveryService) Name() string {
	return "discovery"
}

// createRegistry builds the model registry from configuration.
func (s *DiscoveryService) createRegistry() error {
	if s.registryConfig == nil {
		// Fallback to default if no config provided
		s.registry = registry.NewMemoryModelRegistry(s.logger)
		return nil
	}
	registryConfig := registry.RegistryConfig{
		Type:            s.registryConfig.Type,
		EnableUnifier:   s.registryConfig.EnableUnifier,
		UnificationConf: &s.registryConfig.Unification,
		// Routing strategy must be forwarded so the configured type (strict,
		// optimistic, discovery) takes effect. Without this, registries fall
		// back to strict regardless of what the operator configured.
		RoutingStrategy: &s.registryConfig.RoutingStrategy,
	}
	var err error
	s.registry, err = registry.NewModelRegistry(registryConfig, s.logger)
	if err != nil {
		return fmt.Errorf("failed to create model registry: %w", err)
	}
	return nil
}

// loadEndpointRepository builds the endpoint repository for the configured
// discovery type.
func (s *DiscoveryService) loadEndpointRepository(ctx context.Context) error {
	switch s.config.Type {
	case "static":
		staticRepo := discovery.NewStaticEndpointRepository()
		staticRepo.SetLogger(s.logger)
		staticRepo.SetReasoningTranslation(s.reasoningTranslation)
		if err := staticRepo.LoadFromConfig(ctx, s.config.Static.Endpoints); err != nil {
			return fmt.Errorf("failed to load endpoints from config: %w", err)
		}
		s.endpointRepo = staticRepo
		return nil
	default:
		return fmt.Errorf("unsupported discovery type: %s", s.config.Type)
	}
}

// Start initialises discovery components
func (s *DiscoveryService) Start(ctx context.Context) error {
	s.logger.Info("Initialising discovery service")

	if s.statsService != nil {
		collector, err := s.statsService.GetCollector()
		if err != nil {
			return fmt.Errorf("failed to get stats collector: %w", err)
		}
		s.statsCollector = collector
	}

	if err := s.createRegistry(); err != nil {
		return err
	}

	if err := s.loadEndpointRepository(ctx); err != nil {
		return err
	}

	s.healthChecker = health.NewHTTPHealthCheckerWithDefaults(s.endpointRepo, s.logger)

	// Purge sticky session entries for any backend that goes offline. The purgeFn is
	// nil when sticky sessions are disabled, making this callback a cheap no-op then.
	s.healthChecker.SetUnhealthyCallback(health.UnhealthyCallbackFunc(func(ctx context.Context, _ *domain.Endpoint) {
		fn := s.purgeDeadFn.Load()
		if fn == nil {
			return
		}
		routable, err := s.endpointRepo.GetRoutable(ctx)
		if err != nil {
			s.logger.Warn("Failed to fetch routable endpoints for sticky session purge", "error", err)
			return
		}
		(*fn)(routable)
	}))

	if err := s.healthChecker.StartChecking(ctx); err != nil {
		return fmt.Errorf("failed to start health checker: %w", err)
	}

	// Critical: Run initial health check to validate endpoints immediately.
	// This prevents the proxy from starting with no healthy endpoints.
	if err := s.healthChecker.RunHealthCheck(ctx, true); err != nil {
		s.logger.Warn("Failed to force initial health check", "error", err)
	}

	endpoints, err := s.endpointRepo.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("failed to get endpoints: %w", err)
	}

	for _, endpoint := range endpoints {
		s.logger.Info("Endpoint registered",
			"name", endpoint.Name,
			"url", endpoint.URLString,
			"priority", endpoint.Priority)
	}

	if s.config.ModelDiscovery.Enabled {
		httpClient := newDiscoveryHTTPClient(s.config.ModelDiscovery.Timeout)
		profileFactory, err := profile.NewFactoryWithDefaults()
		if err != nil {
			return fmt.Errorf("failed to create profile factory: %w", err)
		}
		client := discovery.NewHTTPModelDiscoveryClient(profileFactory, s.logger, httpClient)
		discoveryConfig := discovery.DiscoveryConfig{
			Interval:          s.config.ModelDiscovery.Interval,
			Timeout:           s.config.ModelDiscovery.Timeout,
			ConcurrentWorkers: s.config.ModelDiscovery.ConcurrentWorkers,
			RetryAttempts:     s.config.ModelDiscovery.RetryAttempts,
			RetryBackoff:      s.config.ModelDiscovery.RetryBackoff,
		}
		s.modelDiscovery = discovery.NewModelDiscoveryService(client, s.endpointRepo, s.registry, discoveryConfig, s.logger)
		// Indirect, so the proxy layer can wire its hook before or after Start.
		s.modelDiscovery.SetModelsUpdatedFn(func(ep *domain.Endpoint) {
			if fn := s.modelsUpdatedFn.Load(); fn != nil {
				(*fn)(ep)
			}
		})

		if err := s.modelDiscovery.Start(ctx); err != nil {
			return fmt.Errorf("failed to start model discovery: %w", err)
		}

		// Run initial model discovery to populate the catalogue immediately
		if err := s.modelDiscovery.DiscoverAll(ctx); err != nil {
			s.logger.Warn("Initial model discovery failed", "error", err)
		}
	}

	// Set up recovery callback: rediscover the endpoint's models first, so
	// requests the recovery hook re-routes can see what it serves.
	s.healthChecker.SetRecoveryCallback(health.RecoveryCallbackFunc(func(ctx context.Context, endpoint *domain.Endpoint) error {
		if fn := s.recoveredFn.Load(); fn != nil {
			defer (*fn)(endpoint)
		}
		if s.modelDiscovery == nil {
			return nil
		}

		s.logger.Info("Triggering model discovery for recovered endpoint",
			"endpoint", endpoint.Name,
			"url", endpoint.GetURLString())

		// Discover models for the recovered endpoint
		if err := s.modelDiscovery.DiscoverEndpoint(ctx, endpoint); err != nil {
			s.logger.Warn("Failed to discover models for recovered endpoint",
				"endpoint", endpoint.Name,
				"error", err)
			return err
		}

		s.logger.Info("Successfully refreshed models for recovered endpoint",
			"endpoint", endpoint.Name)
		return nil
	}))

	s.logger.Info("Discovery service initialised",
		"type", s.config.Type,
		"endpoints", len(endpoints))

	return nil
}

// Stop gracefully shuts down discovery components
func (s *DiscoveryService) Stop(ctx context.Context) error {
	s.logger.Info(" Stopping discovery service")

	defer func() {
		s.logger.ResetLine()
		s.logger.InfoWithStatus("Stopping discovery service", "OK")
	}()
	if s.healthChecker != nil {
		if err := s.healthChecker.StopChecking(ctx); err != nil {
			s.logger.Warn("  Failed to stop health checker", "error", err)
		}
	}

	if s.modelDiscovery != nil {
		if err := s.modelDiscovery.Stop(ctx); err != nil {
			s.logger.Warn("  Failed to stop model discovery", "error", err)
		}
	}
	return nil
}

// Dependencies returns service dependencies
func (s *DiscoveryService) Dependencies() []string {
	return []string{"stats"}
}

// GetRegistry returns the model registry
func (s *DiscoveryService) GetRegistry() (domain.ModelRegistry, error) {
	if s.registry == nil {
		return nil, errors.New("model registry not initialised")
	}
	return s.registry, nil
}

// GetEndpointRepository returns the endpoint repository
func (s *DiscoveryService) GetEndpointRepository() (domain.EndpointRepository, error) {
	if s.endpointRepo == nil {
		return nil, errors.New("endpoint repository not initialised")
	}
	return s.endpointRepo, nil
}

// GetHealthChecker returns the health checker
func (s *DiscoveryService) GetHealthChecker() (*health.HTTPHealthChecker, error) {
	if s.healthChecker == nil {
		return nil, errors.New("health checker not initialised")
	}
	return s.healthChecker, nil
}

// GetDiscoveryService returns itself as a ports.DiscoveryService
func (s *DiscoveryService) GetDiscoveryService() (ports.DiscoveryService, error) {
	if s.registry == nil || s.endpointRepo == nil {
		return nil, errors.New("discovery service not fully initialised")
	}
	return s, nil
}

// GetHealthyEndpoints implements ports.DiscoveryService
func (s *DiscoveryService) GetHealthyEndpoints(ctx context.Context) ([]*domain.Endpoint, error) {
	if s.endpointRepo == nil {
		return nil, errors.New("endpoint repository not initialized")
	}
	return s.endpointRepo.GetHealthy(ctx)
}

// GetEndpoints implements ports.DiscoveryService
func (s *DiscoveryService) GetEndpoints(ctx context.Context) ([]*domain.Endpoint, error) {
	if s.endpointRepo == nil {
		return nil, errors.New("endpoint repository not initialized")
	}
	return s.endpointRepo.GetAll(ctx)
}

// RefreshEndpoints implements ports.DiscoveryService
func (s *DiscoveryService) RefreshEndpoints(ctx context.Context) error {
	// For static discovery, endpoints don't change, so this is a no-op
	// In a dynamic discovery implementation, this would refresh from the discovery source
	return nil
}

// SetStatsService sets the stats service dependency
func (s *DiscoveryService) SetStatsService(statsService *StatsService) {
	s.statsService = statsService
}

// SetPurgeDeadEndpointsFn registers a function to call with the current routable
// endpoint list whenever a backend transitions to unhealthy. Used by the proxy layer
// to evict sticky session entries for dead backends without waiting for TTL expiry.
func (s *DiscoveryService) SetPurgeDeadEndpointsFn(fn func([]*domain.Endpoint)) {
	s.purgeDeadFn.Store(&fn)
}

// SetEndpointRecoveredFn registers a function to call when a backend recovers,
// after its models have been rediscovered.
func (s *DiscoveryService) SetEndpointRecoveredFn(fn func(*domain.Endpoint)) {
	s.recoveredFn.Store(&fn)
}

// SetModelsUpdatedFn registers a function to call after an endpoint's models
// are discovered, by the periodic cycle or a recovery.
func (s *DiscoveryService) SetModelsUpdatedFn(fn func(*domain.Endpoint)) {
	s.modelsUpdatedFn.Store(&fn)
}

// UpdateEndpointStatus updates the status of an endpoint in the repository
func (s *DiscoveryService) UpdateEndpointStatus(ctx context.Context, endpoint *domain.Endpoint) error {
	if s.endpointRepo == nil {
		return errors.New("endpoint repository not initialized")
	}
	return s.endpointRepo.UpdateEndpoint(ctx, endpoint)
}

// newDiscoveryHTTPClient builds the client model discovery uses. Discovery sends
// the endpoint's auth and custom headers, so it must not route through an
// environment proxy or follow a redirect to another host; both come from the
// shared backend constructor. Timeout is the configured per-request budget.
func newDiscoveryHTTPClient(timeout time.Duration) *http.Client {
	return factory.NewBackendHTTPClient(factory.BackendClientOptions{
		Timeout:             timeout,
		MaxIdleConns:        discovery.DefaultMaxIdleConnections,
		MaxIdleConnsPerHost: discovery.DefaultMaxIdleConnectionsPerHost,
		IdleConnTimeout:     discovery.DefaultIdleConnTimeout,
		TLSHandshakeTimeout: 10 * time.Second,
	})
}
