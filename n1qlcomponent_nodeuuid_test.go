package gocbcore

import (
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/stretchr/testify/mock"
)

// The node UUIDs in testdata/cluster_config_query_node_uuids*.json
const (
	queryNodeUUID128     = "de40b59e8b705b759d5533ab1ee73726" // 192.168.64.128, node1.example.com
	queryNodeUUID129     = "09ea451d2e66d97e7e40d45816fee11d" // 192.168.64.129, node2.example.com
	queryNodeUUID130     = "c224f427a686bcdeb43eb4e6b91c9c7b" // 192.168.64.130, node3.example.com
	queryNodeUUIDMissing = "00000000000000000000000000000000"
)

const (
	queryNodeUUIDsConfig                      = "testdata/cluster_config_query_node_uuids.json"
	queryNodeUUIDsWithoutQueryNodeConfig      = "testdata/cluster_config_query_node_uuids_without_query_node.json"
	queryNodeUUIDsExternalAddressesConfig     = "testdata/cluster_config_query_node_uuids_external_addresses.json"
	queryNodeUUIDsSharedExternalAddressConfig = "testdata/cluster_config_query_node_uuids_shared_external_address.json"
	queryNodeUUIDsMovedNodeConfig             = "testdata/cluster_config_query_node_uuids_moved_node.json"
)

var queryNodeUUIDsByEndpoint = map[string]string{
	"http://192.168.64.128:8093": queryNodeUUID128,
	"http://192.168.64.129:8093": queryNodeUUID129,
	"http://192.168.64.130:8093": queryNodeUUID130,
}

type queryNodeRoutingRoundTripper struct {
	lock      sync.Mutex
	hosts     []string
	onAttempt func(attempt int) error
	// body is the 200 response body, defaulting to a successful empty result.
	body string
}

func (rt *queryNodeRoutingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.lock.Lock()
	attempt := len(rt.hosts)
	rt.hosts = append(rt.hosts, req.URL.Scheme+"://"+req.URL.Host)
	rt.lock.Unlock()

	if rt.onAttempt != nil {
		if err := rt.onAttempt(attempt); err != nil {
			return nil, err
		}
	}

	body := rt.body
	if body == "" {
		body = `{"results":[],"status":"success"}`
	}

	return &http.Response{
		StatusCode: 200,
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
		Request:    req,
	}, nil
}

func (rt *queryNodeRoutingRoundTripper) Hosts() []string {
	rt.lock.Lock()
	defer rt.lock.Unlock()
	out := make([]string, len(rt.hosts))
	copy(out, rt.hosts)
	return out
}

func (suite *UnitTestSuite) queryNodeUUIDRouteConfig(path string, useTLS bool, networkType string) *routeConfig {
	cfgBk := suite.loadConfigFromFile(path)
	return cfgBk.BuildRouteConfig(useTLS, networkType, false, nil)
}

func (suite *UnitTestSuite) newQueryNodeRoutingMux(useTLS bool, cfg *routeConfig) *httpMux {
	cfgMgr := new(mockConfigManager)
	cfgMgr.On("AddConfigWatcher", mock.Anything)

	var tlsConfig *dynTLSConfig
	if useTLS {
		tlsConfig = &dynTLSConfig{}
	}

	mux := newHTTPMux(
		CircuitBreakerConfig{},
		cfgMgr,
		&httpClientMux{tlsConfig: tlsConfig, auth: PasswordAuthProvider{Username: "user", Password: "pass"}},
		false,
	)
	mux.OnNewRouteConfig(cfg)

	return mux
}

func (suite *UnitTestSuite) newQueryNodeRoutingHTTPComponent(mux *httpMux, rt http.RoundTripper) *httpComponent {
	cfgMgr := new(mockConfigManager)
	cfgMgr.On("AddConfigWatcher", mock.Anything)

	return newHTTPComponentWithClient(
		httpComponentProps{},
		&http.Client{Transport: rt},
		mux,
		newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, cfgMgr),
	)
}

func newQueryNodeUUIDRoutingRequest(nodeUUID string, timeout time.Duration) *httpRequest {
	return &httpRequest{
		Service:       N1qlService,
		Method:        "POST",
		Path:          "/query/service",
		NodeUUID:      nodeUUID,
		IsIdempotent:  true,
		Deadline:      time.Now().Add(timeout),
		RetryStrategy: NewBestEffortRetryStrategy(nil),
	}
}

func (suite *UnitTestSuite) TestQueryNodeUUIDRoutingResolvesAddress() {
	type tCase struct {
		name        string
		config      string
		useTLS      bool
		networkType string
		nodeUUID    string
		expected    string
	}
	cases := []tCase{
		{name: "first node", config: queryNodeUUIDsConfig, networkType: "default", nodeUUID: queryNodeUUID128, expected: "http://192.168.64.128:8093"},
		{name: "last node", config: queryNodeUUIDsConfig, networkType: "default", nodeUUID: queryNodeUUID130, expected: "http://192.168.64.130:8093"},
		{name: "tls", config: queryNodeUUIDsConfig, useTLS: true, networkType: "default", nodeUUID: queryNodeUUID130, expected: "https://192.168.64.130:18093"},
		{name: "external", config: queryNodeUUIDsExternalAddressesConfig, networkType: "external", nodeUUID: queryNodeUUID130, expected: "http://node3.example.com:28093"},
		{name: "external tls", config: queryNodeUUIDsExternalAddressesConfig, useTLS: true, networkType: "external", nodeUUID: queryNodeUUID129, expected: "https://node2.example.com:38093"},
	}

	for _, tc := range cases {
		suite.Run(tc.name, func() {
			mux := suite.newQueryNodeRoutingMux(tc.useTLS, suite.queryNodeUUIDRouteConfig(tc.config, tc.useTLS, tc.networkType))
			rt := &queryNodeRoutingRoundTripper{}
			hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

			// Repeat to make sure that we're not just getting lucky with random endpoint selection.
			for i := 0; i < 10; i++ {
				resp, err := hc.DoInternalHTTPRequest(newQueryNodeUUIDRoutingRequest(tc.nodeUUID, time.Second), false)
				suite.Require().NoError(err)
				suite.Assert().Equal(tc.expected, resp.Endpoint)
				suite.Require().NoError(resp.Body.Close())
			}

			for _, host := range rt.Hosts() {
				suite.Assert().Equal(tc.expected, host)
			}
		})
	}
}

func (suite *UnitTestSuite) TestQueryNodeUUIDRoutingPicksUpConfigChangeBetweenAttempts() {
	mux := suite.newQueryNodeRoutingMux(false, suite.queryNodeUUIDRouteConfig(queryNodeUUIDsConfig, false, "default"))
	movedCfg := suite.queryNodeUUIDRouteConfig(queryNodeUUIDsMovedNodeConfig, false, "default")

	rt := &queryNodeRoutingRoundTripper{
		onAttempt: func(attempt int) error {
			if attempt == 0 {
				// The node moves while the first attempt is in flight, and the first attempt fails.
				mux.OnNewRouteConfig(movedCfg)
				return &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
			}
			return nil
		},
	}
	hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

	req := newQueryNodeUUIDRoutingRequest(queryNodeUUID128, 2*time.Second)
	resp, err := hc.DoInternalHTTPRequest(req, false)
	suite.Require().NoError(err)
	suite.Require().NoError(resp.Body.Close())

	suite.Assert().Equal([]string{"http://192.168.64.128:8093", "http://192.168.64.138:8093"}, rt.Hosts())
	suite.Assert().Equal("http://192.168.64.138:8093", resp.Endpoint)
	suite.Assert().Equal(uint32(1), req.RetryAttempts())
}

func (suite *UnitTestSuite) TestQueryNodeUUIDRoutingUnknownNodeFailsWithoutRetry() {
	type tCase struct {
		name     string
		config   string
		nodeUUID string
	}
	cases := []tCase{
		{name: "not in config", config: queryNodeUUIDsConfig, nodeUUID: queryNodeUUIDMissing},
		{name: "node without query service", config: queryNodeUUIDsWithoutQueryNodeConfig, nodeUUID: queryNodeUUID130},
	}

	for _, tc := range cases {
		suite.Run(tc.name, func() {
			mux := suite.newQueryNodeRoutingMux(false, suite.queryNodeUUIDRouteConfig(tc.config, false, "default"))
			rt := &queryNodeRoutingRoundTripper{}
			hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

			req := newQueryNodeUUIDRoutingRequest(tc.nodeUUID, 2*time.Second)
			start := time.Now()
			_, err := hc.DoInternalHTTPRequest(req, false)
			suite.Require().ErrorIs(err, ErrInvalidServer)
			suite.Assert().Less(time.Since(start), time.Second)
			suite.Assert().Empty(rt.Hosts())
			suite.Assert().Zero(req.RetryAttempts())
		})
	}
}

// Ping sets both Endpoint and NodeUUID on the internal request, the endpoint must take precedence.
func (suite *UnitTestSuite) TestQueryNodeUUIDRoutingEndpointTakesPrecedenceInHTTPComponent() {
	mux := suite.newQueryNodeRoutingMux(false, suite.queryNodeUUIDRouteConfig(queryNodeUUIDsConfig, false, "default"))
	rt := &queryNodeRoutingRoundTripper{}
	hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

	req := newQueryNodeUUIDRoutingRequest(queryNodeUUID130, time.Second)
	req.Endpoint = "http://192.168.64.128:8093"
	resp, err := hc.DoInternalHTTPRequest(req, false)
	suite.Require().NoError(err)
	suite.Require().NoError(resp.Body.Close())
	suite.Assert().Equal([]string{"http://192.168.64.128:8093"}, rt.Hosts())
}

// With Private Link every node is reached through the same address, so a specific node cannot be targeted.
func (suite *UnitTestSuite) TestQueryNodeUUIDRoutingSharedAddressNotAvailable() {
	type tCase struct {
		name        string
		networkType string
		nodeUUID    string
		expectedErr error
	}
	cases := []tCase{
		{name: "known node", networkType: "external", nodeUUID: queryNodeUUID128, expectedErr: ErrFeatureNotAvailable},
		// Takes precedence over the node not being in the config.
		{name: "unknown node", networkType: "external", nodeUUID: queryNodeUUIDMissing, expectedErr: ErrFeatureNotAvailable},
		// The shared address is only on the external network, so the default network is unaffected.
		{name: "other network", networkType: "default", nodeUUID: queryNodeUUID128},
		// Requests that do not target a node are unaffected.
		{name: "no node uuid", networkType: "external"},
	}

	for _, tc := range cases {
		suite.Run(tc.name, func() {
			cfg := suite.queryNodeUUIDRouteConfig(queryNodeUUIDsSharedExternalAddressConfig, true, tc.networkType)
			mux := suite.newQueryNodeRoutingMux(true, cfg)
			rt := &queryNodeRoutingRoundTripper{}
			hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

			req := newQueryNodeUUIDRoutingRequest(tc.nodeUUID, 2*time.Second)
			resp, err := hc.DoInternalHTTPRequest(req, false)
			if tc.expectedErr == nil {
				suite.Require().NoError(err)
				suite.Require().NoError(resp.Body.Close())
				return
			}

			suite.Require().ErrorIs(err, tc.expectedErr)
			suite.Assert().Contains(err.Error(), "node UUID affinity is not possible")
			suite.Assert().Empty(rt.Hosts())
			suite.Assert().Zero(req.RetryAttempts())
		})
	}
}

func (suite *UnitTestSuite) TestN1QLQueryEndpointAndNodeUUIDRejected() {
	configC := new(mockConfigManager)
	configC.On("AddConfigWatcher", mock.Anything)

	httpC := new(mockHttpComponentInterface)
	n1qlC := newN1QLQueryComponent(httpC, configC, newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, configC))

	_, err := n1qlC.N1QLQuery(N1QLQueryOptions{
		Payload:  []byte(`{"statement":"SELECT 1"}`),
		Endpoint: "http://192.168.64.128:8093",
		NodeUUID: queryNodeUUID128,
	}, func(reader *N1QLRowReader, err error) {
		suite.T().Errorf("callback should not be called")
	})
	suite.Require().ErrorIs(err, ErrInvalidArgument)
	httpC.AssertNotCalled(suite.T(), "DoInternalHTTPRequest", mock.Anything, mock.Anything)
}

func (suite *UnitTestSuite) TestN1QLQueryPassesNodeUUID() {
	configC := new(mockConfigManager)
	configC.On("AddConfigWatcher", mock.Anything)

	reqCh := make(chan *httpRequest, 1)
	httpC := new(mockHttpComponentInterface)
	httpC.On("DoInternalHTTPRequest", mock.AnythingOfType("*gocbcore.httpRequest"), false).
		Run(func(args mock.Arguments) {
			reqCh <- args.Get(0).(*httpRequest)
		}).
		Return(&HTTPResponse{
			Endpoint:   "http://192.168.64.128:8093",
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"results":[]}`)),
		}, nil)

	n1qlC := newN1QLQueryComponent(httpC, configC, newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, configC))

	waitCh := make(chan error, 1)
	_, err := n1qlC.N1QLQuery(N1QLQueryOptions{
		Payload:  []byte(`{"statement":"SELECT 1"}`),
		NodeUUID: queryNodeUUID128,
	}, func(reader *N1QLRowReader, err error) {
		waitCh <- err
	})
	suite.Require().NoError(err)
	suite.Require().NoError(<-waitCh)

	req := <-reqCh
	suite.Assert().Equal(queryNodeUUID128, req.NodeUUID)
	suite.Assert().Empty(req.Endpoint)
}

func (suite *UnitTestSuite) TestPreparedN1QLQueryNodeUUIDRejected() {
	configC := new(mockConfigManager)
	configC.On("AddConfigWatcher", mock.Anything)

	httpC := new(mockHttpComponentInterface)
	n1qlC := newN1QLQueryComponent(httpC, configC, newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, configC))

	_, err := n1qlC.PreparedN1QLQuery(N1QLQueryOptions{
		Payload:  []byte(`{"statement":"SELECT 1"}`),
		NodeUUID: queryNodeUUID128,
	}, func(reader *N1QLRowReader, err error) {
		suite.T().Errorf("callback should not be called")
	})
	suite.Require().ErrorIs(err, ErrInvalidArgument)
	httpC.AssertNotCalled(suite.T(), "DoInternalHTTPRequest", mock.Anything, mock.Anything)
}

func (suite *UnitTestSuite) newQueryNodeRoutingN1QLComponent(rt http.RoundTripper) *n1qlQueryComponent {
	mux := suite.newQueryNodeRoutingMux(false, suite.queryNodeUUIDRouteConfig(queryNodeUUIDsConfig, false, "default"))
	hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

	configC := new(mockConfigManager)
	configC.On("AddConfigWatcher", mock.Anything)

	return newN1QLQueryComponent(hc, configC, newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, configC))
}

func (suite *UnitTestSuite) doQueryNodeRoutingN1QLQuery(n1qlC *n1qlQueryComponent, nodeUUID string) readerAndError {
	waitCh := make(chan readerAndError, 1)
	_, err := n1qlC.N1QLQuery(N1QLQueryOptions{
		Payload:  []byte(`{"statement":"SELECT 1"}`),
		NodeUUID: nodeUUID,
		Deadline: time.Now().Add(2 * time.Second),
	}, func(reader *N1QLRowReader, err error) {
		waitCh <- readerAndError{reader: reader, err: err}
	})
	suite.Require().NoError(err)

	return <-waitCh
}

// The node that a randomly routed query was sent to is reported, so that the caller can route to it afterwards.
func (suite *UnitTestSuite) TestN1QLRowReaderNodeUUID() {
	n1qlC := suite.newQueryNodeRoutingN1QLComponent(&queryNodeRoutingRoundTripper{})

	res := suite.doQueryNodeRoutingN1QLQuery(n1qlC, "")
	suite.Require().NoError(res.err)
	suite.Require().Contains(queryNodeUUIDsByEndpoint, res.reader.Endpoint())
	suite.Assert().Equal(queryNodeUUIDsByEndpoint[res.reader.Endpoint()], res.reader.NodeUUID())
	suite.Require().NoError(res.reader.Close())

	res = suite.doQueryNodeRoutingN1QLQuery(n1qlC, queryNodeUUID130)
	suite.Require().NoError(res.err)
	suite.Assert().Equal(queryNodeUUID130, res.reader.NodeUUID())
	suite.Require().NoError(res.reader.Close())
}

// The node UUID is also reported when the operation errors.
func (suite *UnitTestSuite) TestN1QLErrorNodeUUID() {
	rt := &queryNodeRoutingRoundTripper{
		onAttempt: func(attempt int) error {
			return errors.New("connection went away")
		},
	}
	n1qlC := suite.newQueryNodeRoutingN1QLComponent(rt)

	res := suite.doQueryNodeRoutingN1QLQuery(n1qlC, "")
	var nErr *N1QLError
	suite.Require().ErrorAs(res.err, &nErr)

	hosts := rt.Hosts()
	suite.Require().Len(hosts, 1)
	suite.Require().Contains(queryNodeUUIDsByEndpoint, hosts[0])
	suite.Assert().Equal(queryNodeUUIDsByEndpoint[hosts[0]], nErr.NodeUUID)
}

// A request that never reached a node reports no node UUID.
func (suite *UnitTestSuite) TestN1QLErrorNodeUUIDNotSent() {
	errs := map[string]error{
		"dial":     &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")},
		"dns dial": &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "node3.example.com"}},
	}
	for name, connectErr := range errs {
		suite.Run(name, func() {
			rt := &queryNodeRoutingRoundTripper{
				onAttempt: func(attempt int) error {
					return connectErr
				},
			}
			n1qlC := suite.newQueryNodeRoutingN1QLComponent(rt)

			res := suite.doQueryNodeRoutingN1QLQuery(n1qlC, queryNodeUUID130)
			var nErr *N1QLError
			suite.Require().ErrorAs(res.err, &nErr)

			suite.Require().NotEmpty(rt.Hosts())
			suite.Assert().Empty(nErr.NodeUUID)
		})
	}
}

// When a retry cannot reach a node, the node that an earlier attempt may have reached is still reported.
func (suite *UnitTestSuite) TestQueryNodeAffinityRoutingKeepsNodeAfterFailedConnect() {
	mux := suite.newQueryNodeRoutingMux(false, suite.queryNodeUUIDRouteConfig(queryNodeUUIDsConfig, false, "default"))
	rt := &queryNodeRoutingRoundTripper{
		onAttempt: func(attempt int) error {
			if attempt == 0 {
				return io.ErrUnexpectedEOF
			}
			return &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		},
	}
	hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

	req := newQueryNodeAffinityRoutingRequest(500 * time.Millisecond)
	_, err := hc.DoInternalHTTPRequest(req, false)
	suite.Require().ErrorIs(err, ErrTimeout)

	hosts := rt.Hosts()
	suite.Require().Greater(len(hosts), 1)
	suite.Require().Contains(queryNodeUUIDsByEndpoint, hosts[0])
	suite.Assert().Equal(queryNodeUUIDsByEndpoint[hosts[0]], req.dispatchNodeUUID)
}

// Errors streamed in a 200 response also report the node UUID.
func (suite *UnitTestSuite) TestN1QLRowReaderErrNodeUUID() {
	n1qlC := suite.newQueryNodeRoutingN1QLComponent(&queryNodeRoutingRoundTripper{
		body: `{"results":[],"errors":[{"code":5000,"msg":"internal error"}],"status":"errors"}`,
	})

	res := suite.doQueryNodeRoutingN1QLQuery(n1qlC, queryNodeUUID130)
	suite.Require().NoError(res.err)
	for res.reader.NextRow() != nil {
	}

	var nErr *N1QLError
	suite.Require().ErrorAs(res.reader.Err(), &nErr)
	suite.Assert().Equal(queryNodeUUID130, nErr.NodeUUID)
	suite.Require().NoError(res.reader.Close())
}

func newQueryNodeAffinityRoutingRequest(timeout time.Duration) *httpRequest {
	return &httpRequest{
		Service:             N1qlService,
		Method:              "POST",
		Path:                "/query/service",
		RequireNodeAffinity: true,
		IsIdempotent:        true,
		Deadline:            time.Now().Add(timeout),
		RetryStrategy:       NewBestEffortRetryStrategy(nil),
	}
}

// Without a node UUID gocbcore picks the node, and reports the one that it picked.
func (suite *UnitTestSuite) TestQueryNodeAffinityRoutingReportsPickedNode() {
	mux := suite.newQueryNodeRoutingMux(false, suite.queryNodeUUIDRouteConfig(queryNodeUUIDsConfig, false, "default"))
	rt := &queryNodeRoutingRoundTripper{}
	hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

	req := newQueryNodeAffinityRoutingRequest(time.Second)
	resp, err := hc.DoInternalHTTPRequest(req, false)
	suite.Require().NoError(err)
	suite.Require().NoError(resp.Body.Close())

	suite.Require().Contains(queryNodeUUIDsByEndpoint, resp.Endpoint)
	suite.Assert().Equal(queryNodeUUIDsByEndpoint[resp.Endpoint], req.dispatchNodeUUID)
}

// A node that the config has no node UUID for cannot be routed to afterwards, so it is never picked.
func (suite *UnitTestSuite) TestRandFromServiceEndpointsWithNodeAffinity() {
	suite.Run("skips endpoints without node uuid", func() {
		ep, err := randFromServiceEndpointsWithNodeAffinity([]routeEndpoint{
			{Address: "http://192.168.64.128:8093"},
			{Address: "http://192.168.64.129:8093", NodeUUID: queryNodeUUID129},
		}, nil)
		suite.Require().NoError(err)
		suite.Assert().Equal(queryNodeUUID129, ep.NodeUUID)
	})

	suite.Run("no endpoints with node uuid", func() {
		_, err := randFromServiceEndpointsWithNodeAffinity([]routeEndpoint{
			{Address: "http://192.168.64.128:8093"},
			{Address: "http://192.168.64.129:8093"},
		}, nil)
		suite.Require().ErrorIs(err, ErrServiceNotAvailable)
	})
}

// With Private Link every node is reached through the same address, so the node that is reached cannot be targeted
// again.
func (suite *UnitTestSuite) TestQueryNodeAffinityRoutingSharedAddressNotAvailable() {
	type tCase struct {
		name        string
		networkType string
		expectedErr error
	}
	cases := []tCase{
		{name: "shared address", networkType: "external", expectedErr: ErrFeatureNotAvailable},
		// The shared address is only on the external network, so the default network is unaffected.
		{name: "other network", networkType: "default"},
	}

	for _, tc := range cases {
		suite.Run(tc.name, func() {
			cfg := suite.queryNodeUUIDRouteConfig(queryNodeUUIDsSharedExternalAddressConfig, true, tc.networkType)
			mux := suite.newQueryNodeRoutingMux(true, cfg)
			rt := &queryNodeRoutingRoundTripper{}
			hc := suite.newQueryNodeRoutingHTTPComponent(mux, rt)

			req := newQueryNodeAffinityRoutingRequest(2 * time.Second)
			resp, err := hc.DoInternalHTTPRequest(req, false)
			if tc.expectedErr == nil {
				suite.Require().NoError(err)
				suite.Require().NoError(resp.Body.Close())
				return
			}

			suite.Require().ErrorIs(err, tc.expectedErr)
			suite.Assert().Contains(err.Error(), "node UUID affinity is not possible")
			suite.Assert().Empty(rt.Hosts())
			suite.Assert().Zero(req.RetryAttempts())
			suite.Assert().Empty(req.dispatchNodeUUID)
		})
	}
}

func (suite *UnitTestSuite) TestN1QLQueryEndpointAndRequireNodeAffinityRejected() {
	configC := new(mockConfigManager)
	configC.On("AddConfigWatcher", mock.Anything)

	httpC := new(mockHttpComponentInterface)
	n1qlC := newN1QLQueryComponent(httpC, configC, newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, configC))

	_, err := n1qlC.N1QLQuery(N1QLQueryOptions{
		Payload:             []byte(`{"statement":"SELECT 1"}`),
		Endpoint:            "http://192.168.64.128:8093",
		RequireNodeAffinity: true,
	}, func(reader *N1QLRowReader, err error) {
		suite.T().Errorf("callback should not be called")
	})
	suite.Require().ErrorIs(err, ErrInvalidArgument)
	httpC.AssertNotCalled(suite.T(), "DoInternalHTTPRequest", mock.Anything, mock.Anything)
}

func (suite *UnitTestSuite) TestN1QLQueryPassesRequireNodeAffinity() {
	configC := new(mockConfigManager)
	configC.On("AddConfigWatcher", mock.Anything)

	reqCh := make(chan *httpRequest, 1)
	httpC := new(mockHttpComponentInterface)
	httpC.On("DoInternalHTTPRequest", mock.AnythingOfType("*gocbcore.httpRequest"), false).
		Run(func(args mock.Arguments) {
			reqCh <- args.Get(0).(*httpRequest)
		}).
		Return(&HTTPResponse{
			Endpoint:   "http://192.168.64.128:8093",
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"results":[]}`)),
		}, nil)

	n1qlC := newN1QLQueryComponent(httpC, configC, newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, configC))

	waitCh := make(chan error, 1)
	_, err := n1qlC.N1QLQuery(N1QLQueryOptions{
		Payload:             []byte(`{"statement":"SELECT 1"}`),
		RequireNodeAffinity: true,
	}, func(reader *N1QLRowReader, err error) {
		waitCh <- err
	})
	suite.Require().NoError(err)
	suite.Require().NoError(<-waitCh)

	req := <-reqCh
	suite.Assert().True(req.RequireNodeAffinity)
	suite.Assert().Empty(req.NodeUUID)
	suite.Assert().Empty(req.Endpoint)
}

func (suite *UnitTestSuite) TestPreparedN1QLQueryRequireNodeAffinityRejected() {
	configC := new(mockConfigManager)
	configC.On("AddConfigWatcher", mock.Anything)

	httpC := new(mockHttpComponentInterface)
	n1qlC := newN1QLQueryComponent(httpC, configC, newTracerComponent(&noopTracer{}, nil, "", true, &noopMeter{}, configC))

	_, err := n1qlC.PreparedN1QLQuery(N1QLQueryOptions{
		Payload:             []byte(`{"statement":"SELECT 1"}`),
		RequireNodeAffinity: true,
	}, func(reader *N1QLRowReader, err error) {
		suite.T().Errorf("callback should not be called")
	})
	suite.Require().ErrorIs(err, ErrInvalidArgument)
	httpC.AssertNotCalled(suite.T(), "DoInternalHTTPRequest", mock.Anything, mock.Anything)
}
