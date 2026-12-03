package gocbcore

import (
	"crypto/x509"
	"fmt"
	"sync"
	"time"
)

type clusterAgent struct {
	defaultRetryStrategy RetryStrategy

	connectionSettingsLock sync.Mutex
	auth                   AuthProvider
	tlsConfig              *dynTLSConfig
	verifyPeerCertificate  func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error
	tlsRootCAProvider      func() *x509.CertPool

	httpMux     *httpMux
	tracer      *tracerComponent
	telemetry   *telemetryComponent
	http        *httpComponent
	diagnostics *diagnosticsComponent
	n1ql        *n1qlQueryComponent
	analytics   *analyticsQueryComponent
	search      *searchQueryComponent
	views       *viewQueryComponent

	revLock  sync.Mutex
	revID    int64
	revEpoch int64

	configWatchLock sync.Mutex
	configWatchers  []routeConfigWatcher
}

func createClusterAgent(config *clusterAgentConfig) (*clusterAgent, error) {
	c := &clusterAgent{
		defaultRetryStrategy: config.DefaultRetryStrategy,
	}

	userAgent := config.UserAgent

	c.tracer = newTracerComponent(
		config.TracerConfig.Tracer,
		config.ObservabilityConfig.SemanticConventionOptIn,
		"",
		config.TracerConfig.NoRootTraceSpans,
		config.MeterConfig.Meter,
		c)

	tlsConfig, err := setupTLSConfig(config.SeedConfig.MemdAddrs, config.SecurityConfig)
	if err != nil {
		return nil, err
	}

	c.tlsConfig = tlsConfig
	c.verifyPeerCertificate = config.SecurityConfig.VerifyPeerCertificateFn
	c.tlsRootCAProvider = initialTLSRootCAProvider(tlsConfig, config.SecurityConfig.TLSRootCAProvider)

	// App telemetry not supported in ns_server mode
	if !config.SecurityConfig.NoTLSSeedNode {
		c.telemetry = newTelemetryComponent(telemetryComponentProps{
			reporter:  config.TelemetryConfig.TelemetryReporter,
			auth:      config.SecurityConfig.Auth,
			tlsConfig: tlsConfig,
			agent:     agentName(userAgent),
			cfgMgr:    c,
		})
	}

	if c.defaultRetryStrategy == nil {
		c.defaultRetryStrategy = newFailFastRetryStrategy()
	}

	httpIdleConnTimeout := 1000 * time.Millisecond
	if config.HTTPConfig.IdleConnectionTimeout > 0 {
		httpIdleConnTimeout = config.HTTPConfig.IdleConnectionTimeout
	}
	httpConnectTimeout := 30 * time.Second
	if config.HTTPConfig.ConnectTimeout > 0 {
		httpConnectTimeout = config.HTTPConfig.ConnectTimeout
	}

	circuitBreakerConfig := config.CircuitBreakerConfig

	httpEpList := routeEndpoints{}
	for _, hostPort := range config.SeedConfig.HTTPAddrs {
		if config.SecurityConfig.UseTLS && !config.SecurityConfig.NoTLSSeedNode {
			ep := routeEndpoint{
				Address:    fmt.Sprintf("https://%s", hostPort),
				IsSeedNode: true,
			}
			httpEpList.SSLEndpoints = append(httpEpList.SSLEndpoints, ep)
		} else {
			ep := routeEndpoint{
				Address:    fmt.Sprintf("http://%s", hostPort),
				IsSeedNode: true,
			}
			httpEpList.NonSSLEndpoints = append(httpEpList.NonSSLEndpoints, ep)
		}
	}

	c.httpMux = newHTTPMux(
		circuitBreakerConfig,
		c,
		&httpClientMux{tlsConfig: tlsConfig, auth: config.SecurityConfig.Auth},
		config.SecurityConfig.NoTLSSeedNode,
	)
	c.http = newHTTPComponent(
		httpComponentProps{
			UserAgent:                userAgent,
			DefaultRetryStrategy:     c.defaultRetryStrategy,
			AllowEnterpriseAnalytics: config.InternalConfig.AllowEnterpriseAnalytics,
		},
		httpClientProps{
			maxIdleConns:        config.HTTPConfig.MaxIdleConns,
			maxIdleConnsPerHost: config.HTTPConfig.MaxIdleConnsPerHost,
			idleTimeout:         httpIdleConnTimeout,
			connectTimeout:      httpConnectTimeout,
		},
		c.httpMux,
		c.tracer,
		c.telemetry,
	)
	c.n1ql = newN1QLQueryComponent(c.http, c, c.tracer)
	c.analytics = newAnalyticsQueryComponent(c.http, c.tracer)
	c.search = newSearchQueryComponent(c.http, c, c.tracer)
	c.views = newViewQueryComponent(c.http, c.tracer)
	// diagnostics at this level will never need to hook KV. There are no persistent connections
	// so Diagnostics calls should be blocked. Ping and WaitUntilReady will only try HTTP services.
	c.diagnostics = newDiagnosticsComponent(nil, c.httpMux, c.http, "", c.defaultRetryStrategy, nil)

	// Kick everything off.
	cfg := &routeConfig{
		mgmtEpList: httpEpList,
		revID:      -1,
	}

	c.httpMux.OnNewRouteConfig(cfg)

	return c, nil
}

func (agent *clusterAgent) RegisterWith(cfgMgr configManager, dialer *memdClientDialerComponent) {
	cfgMgr.AddConfigWatcher(agent)
	dialer.AddBootstrapFailHandler(agent.diagnostics)
}

func (agent *clusterAgent) UnregisterWith(cfgMgr configManager, dialer *memdClientDialerComponent) {
	cfgMgr.RemoveConfigWatcher(agent)
	dialer.RemoveBootstrapFailHandler(agent.diagnostics)
}

func (agent *clusterAgent) AddConfigWatcher(watcher routeConfigWatcher) {
	agent.configWatchLock.Lock()
	agent.configWatchers = append(agent.configWatchers, watcher)
	agent.configWatchLock.Unlock()
}

func (agent *clusterAgent) RemoveConfigWatcher(watcher routeConfigWatcher) {
	var idx int
	agent.configWatchLock.Lock()
	for i, w := range agent.configWatchers {
		if w == watcher {
			idx = i
		}
	}

	if idx == len(agent.configWatchers) {
		agent.configWatchers = agent.configWatchers[:idx]
	} else {
		agent.configWatchers = append(agent.configWatchers[:idx], agent.configWatchers[idx+1:]...)
	}
	agent.configWatchLock.Unlock()
}

func (agent *clusterAgent) OnNewRouteConfig(cfg *routeConfig) {
	agent.revLock.Lock()
	// This could be coming from multiple agents so we need to make sure that it's up to date with what we've seen.
	// We allow a config rev of -1 to be applied to halt sending http requests.
	if cfg.revID > -1 && !revIsNewer(cfg.revID, cfg.revEpoch, agent.revID, agent.revEpoch) {
		agent.revLock.Unlock()
		return
	}

	logDebugf("Cluster agent applying config rev id: %d, rev epoch: %d\n", cfg.revID, cfg.revEpoch)

	agent.revID = cfg.revID
	agent.revEpoch = cfg.revEpoch
	agent.revLock.Unlock()

	agent.configWatchLock.Lock()
	watchers := make([]routeConfigWatcher, len(agent.configWatchers))
	copy(watchers, agent.configWatchers)
	agent.configWatchLock.Unlock()

	for _, watcher := range watchers {
		watcher.OnNewRouteConfig(cfg)
	}
}

// N1QLQuery executes a N1QL query against a random connected agent.
func (agent *clusterAgent) N1QLQuery(opts N1QLQueryOptions, cb N1QLQueryCallback) (PendingOp, error) {
	return agent.n1ql.N1QLQuery(opts, cb)
}

// PreparedN1QLQuery executes a prepared N1QL query against a random connected agent.
func (agent *clusterAgent) PreparedN1QLQuery(opts N1QLQueryOptions, cb N1QLQueryCallback) (PendingOp, error) {
	return agent.n1ql.PreparedN1QLQuery(opts, cb)
}

// AnalyticsQuery executes an analytics query against a random connected agent.
func (agent *clusterAgent) AnalyticsQuery(opts AnalyticsQueryOptions, cb AnalyticsQueryCallback) (PendingOp, error) {
	return agent.analytics.AnalyticsQuery(opts, cb)
}

// SearchQuery executes a Search query against a random connected agent.
func (agent *clusterAgent) SearchQuery(opts SearchQueryOptions, cb SearchQueryCallback) (PendingOp, error) {
	return agent.search.SearchQuery(opts, cb)
}

// ViewQuery executes a view query against a random connected agent.
func (agent *clusterAgent) ViewQuery(opts ViewQueryOptions, cb ViewQueryCallback) (PendingOp, error) {
	return agent.views.ViewQuery(opts, cb)
}

// DoHTTPRequest will perform an HTTP request against one of the HTTP
// services which are available within the SDK, using a random connected agent.
func (agent *clusterAgent) DoHTTPRequest(req *HTTPRequest, cb DoHTTPRequestCallback) (PendingOp, error) {
	return agent.http.DoHTTPRequest(req, cb)
}

// Ping pings all of the servers we are connected to and returns
// a report regarding the pings that were performed.
func (agent *clusterAgent) Ping(opts PingOptions, cb PingCallback) (PendingOp, error) {
	for _, srv := range opts.ServiceTypes {
		if srv == MemdService {
			return nil, wrapError(errInvalidArgument, "memd service is not valid for use with clusterAgent")
		} else if srv == CapiService {
			return nil, wrapError(errInvalidArgument, "capi service is not valid for use with clusterAgent")
		}
	}

	if len(opts.ServiceTypes) == 0 {
		opts.ServiceTypes = []ServiceType{CbasService, FtsService, N1qlService, MgmtService}
		opts.ignoreMissingServices = true
	}

	return agent.diagnostics.Ping(opts, cb)
}

// WaitUntilReady returns whether or not the Agent has seen a valid cluster config.
func (agent *clusterAgent) WaitUntilReady(deadline time.Time, opts WaitUntilReadyOptions, cb WaitUntilReadyCallback) (PendingOp, error) {
	for _, srv := range opts.ServiceTypes {
		if srv == MemdService {
			return nil, wrapError(errInvalidArgument, "memd service is not valid for use with clusterAgent")
		} else if srv == CapiService {
			return nil, wrapError(errInvalidArgument, "capi service is not valid for use with clusterAgent")
		}
	}

	forceWait := true
	if len(opts.ServiceTypes) == 0 {
		forceWait = false
		opts.ServiceTypes = []ServiceType{CbasService, FtsService, N1qlService, MgmtService}
	}

	return agent.diagnostics.WaitUntilReady(deadline, forceWait, opts, cb)
}

// Close shuts down the agent, closing the underlying http client. This does not cause the agent
// to unregister itself with any configuration providers so be sure to do that first.
func (agent *clusterAgent) Close() error {
	// Close the transports so that they don't hold open goroutines.
	agent.http.Close()

	return nil
}

func (agent *clusterAgent) ReconfigureSecurity(opts ReconfigureSecurityOptions) error {
	auth := opts.Auth
	agent.connectionSettingsLock.Lock()
	if auth == nil {
		auth = agent.auth
	}

	// If VerifyPeerCertificateFn is not provided, keep the existing one. This is
	// tracked independently of tlsConfig so that it survives a TLS disable/enable cycle.
	if opts.VerifyPeerCertificateFn == nil {
		opts.VerifyPeerCertificateFn = agent.verifyPeerCertificate
	}

	// If TLSRootCAProvider is not provided, keep the existing one, for the same reason as VerifyPeerCertificateFn.
	caProvider := opts.TLSRootCAProvider
	if caProvider == nil {
		caProvider = agent.tlsRootCAProvider
	}

	var tlsConfig *dynTLSConfig
	if opts.UseTLS {
		var err error
		caProvider, err = tlsRootCAProviderOrDefault(caProvider)
		if err != nil {
			agent.connectionSettingsLock.Unlock()
			return err
		}
		tlsConfig = createTLSConfig(auth, nil, caProvider, opts.VerifyPeerCertificateFn)
	}

	agent.auth = auth
	agent.tlsConfig = tlsConfig
	agent.verifyPeerCertificate = opts.VerifyPeerCertificateFn
	agent.tlsRootCAProvider = caProvider
	agent.connectionSettingsLock.Unlock()

	agent.httpMux.UpdateTLS(tlsConfig, auth)
	if agent.telemetry != nil { // We don't create a telemetry component when NoTLSSeedNode is set.
		agent.telemetry.UpdateTLS(tlsConfig, auth)
	}
	return nil
}
