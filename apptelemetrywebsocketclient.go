package gocbcore

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	telemetryWebsocketClientMinBackoff          = 100 * time.Millisecond
	telemetryWebsocketClientDefaultMaxBackoff   = 1 * time.Hour
	telemetryWebsocketClientDefaultPingInterval = 30 * time.Second
	telemetryWebsocketClientDefaultPingTimeout  = 2 * time.Second
	telemetryWebsocketClientHandshakeTimeout    = 45 * time.Second
)

type telemetryCommand uint8

const (
	telemetryCommandGetTelemetry = telemetryCommand(0x00)
)

type telemetryStatus uint8

const (
	telemetryStatusSuccess        = telemetryStatus(0x00)
	telemetryStatusUnknownCommand = telemetryStatus(0x01)
)

type telemetryResponse struct {
	status telemetryStatus
	data   []byte
}

func (r *telemetryResponse) encode() []byte {
	encoded := r.data
	encoded = append(encoded, byte(0))
	copy(encoded[1:], encoded)
	encoded[0] = byte(r.status)
	return encoded
}

type telemetryEndpoints struct {
	epList    []routeEndpoint
	tlsConfig *dynTLSConfig
	auth      AuthProvider
}

func (e *telemetryEndpoints) selectEndpoint(excludeAddress string) (string, bool) {
	if len(e.epList) == 0 {
		return "", false
	}

	var candidates []string
	for _, ep := range e.epList {
		if ep.Address != excludeAddress {
			candidates = append(candidates, ep.Address)
		}
	}

	if len(candidates) == 0 {
		// This means that we only have a single endpoint or multiple endpoints exist but have the same address.
		// Multiple endpoints with the same address is possible in load balanced environments.
		return e.epList[0].Address, true
	}

	return candidates[rand.Intn(len(candidates))], true // #nosec G404
}

func (e *telemetryEndpoints) createTLSConfig(address string) (*tls.Config, error) {
	if e.tlsConfig == nil {
		return nil, nil
	}

	return e.tlsConfig.MakeForAddr(trimSchemePrefix(address))
}

func (e *telemetryEndpoints) getAuthHeader(address string) (http.Header, error) {
	credsReq := AuthCredsRequest{Service: MgmtService, Endpoint: address}

	if a, ok := e.auth.(AuthProviderJWT); ok {
		token, err := a.JWT(credsReq)
		if err != nil {
			return nil, err
		}
		if len(token) > 0 {
			return http.Header{
				"Authorization": []string{"Bearer " + token},
			}, nil
		}
	}

	creds, err := e.auth.Credentials(credsReq)
	if err != nil {
		return nil, err
	}
	if len(creds) != 1 {
		return nil, errInvalidCredentials
	}

	if creds[0].Username == "" && creds[0].Password == "" {
		return http.Header{}, nil
	}

	return http.Header{
		"Authorization": []string{
			"Basic " + base64.StdEncoding.EncodeToString(
				[]byte(fmt.Sprintf("%s:%s", creds[0].Username, creds[0].Password))),
		},
	}, nil
}

type telemetryWebsocketClient struct {
	endpoints      telemetryEndpoints
	fixedEndpoints bool

	maxBackoff   time.Duration
	pingInterval time.Duration
	pingTimeout  time.Duration

	getMetricsFn func() string

	endpointLookupMutex sync.Mutex
	lastEndpointAddress string
	connInitiated       atomic.Bool // This is set to true if there is an active connection attempt loop in progress.

	shutdownSig  chan struct{}
	shutdownOnce sync.Once
}

func newTelemetryWebsocketClient(maxBackoff, pingInterval, pingTimeout time.Duration, getMetricsFn func() string) *telemetryWebsocketClient {
	if maxBackoff == time.Duration(0) {
		maxBackoff = telemetryWebsocketClientDefaultMaxBackoff
	}
	if pingInterval == time.Duration(0) {
		pingInterval = telemetryWebsocketClientDefaultPingInterval
	}
	if pingTimeout == time.Duration(0) {
		pingTimeout = telemetryWebsocketClientDefaultPingTimeout
	}

	w := &telemetryWebsocketClient{
		maxBackoff:   maxBackoff,
		pingInterval: pingInterval,
		pingTimeout:  pingTimeout,
		getMetricsFn: getMetricsFn,
		shutdownSig:  make(chan struct{}),
	}

	return w
}

func (w *telemetryWebsocketClient) connectionInitiated() bool {
	return w.connInitiated.Load()
}

func (w *telemetryWebsocketClient) hasFixedEndpoints() bool {
	return w.fixedEndpoints
}

func (w *telemetryWebsocketClient) updateEndpoints(endpoints telemetryEndpoints) {
	if w.fixedEndpoints {
		// We shouldn't get here (telemetry components will not be listening to config updates in this case), but if
		// we do then ignore the update.
		return
	}

	w.endpointLookupMutex.Lock()
	w.endpoints = endpoints
	w.endpointLookupMutex.Unlock()
}

func (w *telemetryWebsocketClient) connectIfNotStarted() {
	props, ok := w.createConnectionAttemptProps(false)
	if !ok {
		return
	}

	go w.connectionLoop(props)
}

type telemetryWebsocketClientConnectionProps struct {
	address string
	// endpoints is the endpoint set address was picked from. The auth header and TLS config are made from it.
	endpoints telemetryEndpoints
}

// createConnectionAttemptProps picks the endpoint for a connection attempt. isRetry is true if it is called by the
// connection loop, which already holds connInitiated, to retry.
func (w *telemetryWebsocketClient) createConnectionAttemptProps(isRetry bool) (telemetryWebsocketClientConnectionProps, bool) {
	w.endpointLookupMutex.Lock()
	defer w.endpointLookupMutex.Unlock()

	// Only one connection loop may run. A retry is made by the loop that holds connInitiated.
	if !isRetry {
		shouldConnect := w.connInitiated.CompareAndSwap(false, true)
		if !shouldConnect {
			return telemetryWebsocketClientConnectionProps{}, false
		}
	}

	address, ok := w.endpoints.selectEndpoint(w.lastEndpointAddress)
	if !ok {
		if isRetry {
			// There were endpoints when the connection loop started.
			logInfof("App telemetry is off: the cluster no longer advertises a telemetry endpoint")
		} else {
			logDebugf("No app telemetry endpoints available")
		}
		w.connInitiated.Store(false)
		return telemetryWebsocketClientConnectionProps{}, false
	}

	w.lastEndpointAddress = address

	return telemetryWebsocketClientConnectionProps{
		address:   address,
		endpoints: w.endpoints,
	}, true
}

func (w *telemetryWebsocketClient) connectionLoop(props telemetryWebsocketClientConnectionProps) {
	defer w.connInitiated.Store(false)

	// Cancel the context when the client is closed, so that in-flight dials, reads, writes and pings are aborted.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-w.shutdownSig:
			cancel()
		case <-ctx.Done():
		}
	}()

	backoffCalculator := ExponentialBackoff(telemetryWebsocketClientMinBackoff, w.maxBackoff, 2)
	var retryAttempts uint32 = 0

	for {
		connectRes := w.connectAndServe(ctx, props)
		if connectRes.connected {
			retryAttempts = 0 // We created a connection successfully, reset exponential backoff
		}
		if ctx.Err() != nil {
			if connectRes.connected {
				logInfof("Disconnected from app telemetry endpoint %s after %s: App Telemetry reporter shutting down",
					maybeRedactSystemData(props.address), connectRes.uptime)
			}
			return
		}

		backoff := backoffCalculator(retryAttempts)
		retryAttempts++
		if connectRes.connected {
			logInfof("Disconnected from app telemetry endpoint %s after %s: %s; reconnecting in %s",
				maybeRedactSystemData(props.address), connectRes.uptime, telemetryDisconnectReason(connectRes.err), backoff)
		} else {
			// Dial errors can contain the address, e.g. a net.OpError.
			logWarnf("Failed to connect to app telemetry endpoint %s: %s; retrying in %s",
				maybeRedactSystemData(props.address), maybeRedactSystemData(connectRes.err), backoff)
		}

		select {
		case <-ctx.Done():
			logInfof("App telemetry websocket client shutting down, canceling connection attempt")
			return
		case <-time.After(backoff):
		}

		var ok bool
		props, ok = w.createConnectionAttemptProps(true)
		if !ok {
			return
		}
	}
}

// telemetryConnectionResult describes how a connection attempt ended.
type telemetryConnectionResult struct {
	// connected is true if the connection was established.
	connected bool
	// uptime is how long the connection was up, if it was established.
	uptime time.Duration
	// err is why the connection attempt failed, or why the connection closed.
	err error
}

func (w *telemetryWebsocketClient) connectAndServe(ctx context.Context, props telemetryWebsocketClientConnectionProps) telemetryConnectionResult {
	conn, err := w.dialConn(ctx, props)
	if err != nil {
		if ctx.Err() != nil {
			logInfof("App telemetry websocket client shutting down, canceled connection attempt")
		}
		return telemetryConnectionResult{
			err: err,
		}
	}

	source := "from cluster config"
	if w.fixedEndpoints {
		source = "from the app telemetry endpoint setting"
	}
	logInfof("Connected to app telemetry endpoint %s (%s)", maybeRedactSystemData(props.address), source)
	connectedAt := time.Now()

	serveErr := w.serve(ctx, conn) // Serving always exits with an error.
	uptime := time.Since(connectedAt).Round(time.Second)
	closeErr := conn.CloseNow()
	if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		logInfof("Got error when closing app telemetry websocket connection: %v", closeErr)
	}
	return telemetryConnectionResult{
		connected: true,
		uptime:    uptime,
		err:       serveErr,
	}
}

// telemetryDisconnectReason describes why an app telemetry connection closed, for logging.
func telemetryDisconnectReason(err error) string {
	if closeErr, ok := errors.AsType[websocket.CloseError](err); ok {
		if closeErr.Reason != "" {
			// The server sets the reason: quote it, so that control characters in it cannot break up the log line.
			return fmt.Sprintf("closed by server (%s: %q)", closeErr.Code, closeErr.Reason)
		}
		return fmt.Sprintf("closed by server (%s)", closeErr.Code)
	}
	// Other errors can contain the local and remote addresses, e.g. a net.OpError.
	return maybeRedactSystemData(err)
}

func (w *telemetryWebsocketClient) dialConn(ctx context.Context, props telemetryWebsocketClientConnectionProps) (*websocket.Conn, error) {
	var header http.Header
	if !w.fixedEndpoints {
		var err error
		header, err = props.endpoints.getAuthHeader(props.address)
		if err != nil {
			return nil, fmt.Errorf("failed to create auth header: %w", err)
		}
	}

	tlsConfig, err := props.endpoints.createTLSConfig(props.address)
	if err != nil {
		return nil, fmt.Errorf("failed to create TLS config: %w", err)
	}

	logDebugf("Connecting to app telemetry endpoint: dialing %s", props.address)

	ctx, cancel := context.WithTimeout(ctx, telemetryWebsocketClientHandshakeTimeout)
	defer cancel()

	transport := &http.Transport{
		TLSClientConfig: tlsConfig,
	}
	// If the server rejects the upgrade (e.g. 401), the connection is returned to this transport's idle pool. The
	// transport is not reused, so close any idle connections. A successful upgrade takes the connection out of the
	// pool, so this does not affect the websocket connection.
	defer transport.CloseIdleConnections()

	opts := &websocket.DialOptions{
		HTTPClient: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		HTTPHeader:      header,
		CompressionMode: websocket.CompressionDisabled,
	}

	conn, _, err := websocket.Dial(ctx, props.address, opts) //nolint:bodyclose
	if err != nil {
		return nil, err
	}

	return conn, nil
}

// serve runs the read-write pump and pings the server, until either fails. It always returns an error.
func (w *telemetryWebsocketClient) serve(ctx context.Context, conn *websocket.Conn) error {
	pingLoopCtx, cancel := context.WithCancel(ctx)
	pingLoopDone := make(chan error, 1)
	go func() {
		pingLoopDone <- w.pingLoop(pingLoopCtx, conn)
	}()

	pumpErr := w.readWritePump(ctx, conn)
	cancel()
	pingErr := <-pingLoopDone

	// A failed ping closes the connection, which makes the read or write fail with net.ErrClosed: the ping error is
	// then the real reason. Otherwise, the pump error is, e.g. the server closed the connection, even if a ping in
	// flight failed because of it.
	if pingErr != nil && errors.Is(pumpErr, net.ErrClosed) {
		return pingErr
	}
	return pumpErr
}

// readWritePump responds to requests from the server until reading or writing fails. It always returns an error.
func (w *telemetryWebsocketClient) readWritePump(ctx context.Context, conn *websocket.Conn) error {
	for {
		_, message, err := conn.Read(ctx)
		if err != nil {
			return wrapError(err, "Error reading from app telemetry websocket")
		}
		if len(message) == 0 {
			// The message must contain at least the command byte. Treat this as a protocol error and reconnect.
			return wrapError(errProtocol, "Received empty message from app telemetry websocket")
		}
		cmd := telemetryCommand(message[0])

		var resp telemetryResponse
		switch cmd {
		case telemetryCommandGetTelemetry:
			logSchedf("Received GET_TELEMETRY command from server telemetry collector")
			resp.status = telemetryStatusSuccess
			metrics := w.getMetricsFn()
			resp.data = []byte(metrics)
		default:
			logSchedf("Received unknown command from server telemetry collector")
			resp.status = telemetryStatusUnknownCommand
		}
		logSchedf("Sending telemetry response to server telemetry collector. Size=%d bytes", len(resp.data))
		err = conn.Write(ctx, websocket.MessageBinary, resp.encode())
		if err != nil {
			return wrapError(err, "Error writing to app telemetry websocket")
		}
	}
}

// pingLoop pings the server until ctx is done, then returns nil. If a ping fails, it closes the connection and returns
// the ping error.
func (w *telemetryWebsocketClient) pingLoop(ctx context.Context, conn *websocket.Conn) error {
	ticker := time.NewTicker(w.pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, w.pingTimeout)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					// The pump has exited or the client is closing, the connection is being torn down anyway.
					return nil
				}
				logDebugf("Error pinging telemetry reporter websocket, closing connection: %v", err)
				closeErr := conn.CloseNow()
				if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					logInfof("Got error when closing app telemetry websocket connection: %v", closeErr)
				}
				return wrapError(err, "ping failed")
			}
		}
	}
}

func (w *telemetryWebsocketClient) Close() {
	logDebugf("Closing app telemetry websocket client")
	w.shutdownOnce.Do(func() {
		close(w.shutdownSig)
	})
}
