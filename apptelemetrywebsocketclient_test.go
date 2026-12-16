package gocbcore

import (
	"context"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

func (suite *UnitTestSuite) newTelemetryTestServer(handler func(conn *websocket.Conn, r *http.Request)) (*httptest.Server, string) {
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(rw, r, nil)
		if !suite.Assert().NoError(err) {
			return
		}
		defer func() {
			_ = conn.CloseNow()
		}()

		handler(conn, r)
	}))

	return srv, strings.Replace(srv.URL, "http://", "ws://", 1)
}

func (suite *UnitTestSuite) closeTelemetryClient(client *telemetryWebsocketClient) {
	client.Close()
	suite.Require().Eventually(func() bool { return !client.connectionInitiated() }, 5*time.Second, 10*time.Millisecond)
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientRequestResponse() {
	type result struct {
		authHeader string
		responses  [][]byte
	}
	resultCh := make(chan result, 1)

	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		const unknownTelemetryCommand = 0x7f

		res := result{authHeader: r.Header.Get("Authorization")}
		for _, cmd := range []byte{byte(telemetryCommandGetTelemetry), byte(unknownTelemetryCommand)} {
			if err := conn.Write(ctx, websocket.MessageBinary, []byte{cmd}); err != nil {
				return
			}
			typ, msg, err := conn.Read(ctx)
			if err != nil {
				return
			}
			suite.Assert().Equal(websocket.MessageBinary, typ)
			res.responses = append(res.responses, msg)
		}
		resultCh <- res
	})
	defer srv.Close()

	client := newTelemetryWebsocketClient(time.Second, time.Hour, time.Second, func() string {
		return "some_metric 1"
	})
	defer suite.closeTelemetryClient(client)
	client.endpoints = telemetryEndpoints{
		epList: []routeEndpoint{{Address: address}},
		auth:   PasswordAuthProvider{Username: "user", Password: "pass"},
	}
	client.connectIfNotStarted()

	select {
	case res := <-resultCh:
		suite.Assert().Equal("Basic "+base64.StdEncoding.EncodeToString([]byte("user:pass")), res.authHeader)
		suite.Require().Len(res.responses, 2)
		suite.Assert().Equal(append([]byte{byte(telemetryStatusSuccess)}, []byte("some_metric 1")...), res.responses[0])
		suite.Assert().Equal([]byte{byte(telemetryStatusUnknownCommand)}, res.responses[1])
	case <-time.After(10 * time.Second):
		suite.T().Fatal("timed out waiting for telemetry responses")
	}
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientReconnectsWhenPongsNotReceived() {
	var connections atomic.Int32
	serverDone := make(chan struct{})
	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		connections.Add(1)
		// Never read from the connection, so pings are never answered.
		<-serverDone
	})
	defer srv.Close()
	defer close(serverDone)

	client := newTelemetryWebsocketClient(100*time.Millisecond, 20*time.Millisecond, 20*time.Millisecond, func() string { return "" })
	defer suite.closeTelemetryClient(client)
	client.fixedEndpoints = true
	client.endpoints = telemetryEndpoints{epList: []routeEndpoint{{Address: address}}}
	client.connectIfNotStarted()

	suite.Require().Eventually(func() bool { return connections.Load() >= 2 }, 5*time.Second, 10*time.Millisecond)

	// Closing the client while it is reconnecting (connected or in backoff) should stop the connection loop.
	client.Close()
	suite.Assert().Eventually(func() bool { return !client.connectionInitiated() }, 5*time.Second, 10*time.Millisecond)
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientCloseClosesConnection() {
	connClosed := make(chan error, 1)
	connOpened := make(chan struct{})
	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		// Do a request/response round trip, so we know the client has finished dialing and is in its read loop.
		if err := conn.Write(context.Background(), websocket.MessageBinary, []byte{byte(telemetryCommandGetTelemetry)}); err != nil {
			return
		}
		if _, _, err := conn.Read(context.Background()); err != nil {
			return
		}
		close(connOpened)

		_, _, err := conn.Read(context.Background())
		connClosed <- err
	})
	defer srv.Close()

	client := newTelemetryWebsocketClient(time.Second, time.Hour, time.Second, func() string { return "" })
	client.fixedEndpoints = true
	client.endpoints = telemetryEndpoints{epList: []routeEndpoint{{Address: address}}}
	client.connectIfNotStarted()

	select {
	case <-connOpened:
	case <-time.After(5 * time.Second):
		suite.T().Fatal("timed out waiting for connection")
	}

	client.Close()
	// Closing twice must be safe.
	client.Close()

	select {
	case err := <-connClosed:
		// The client closes the connection without a close handshake.
		suite.Assert().Error(err)
		suite.Assert().Equal(websocket.StatusCode(-1), websocket.CloseStatus(err))
	case <-time.After(5 * time.Second):
		suite.T().Fatal("timed out waiting for connection to be closed by client")
	}
	suite.Assert().Eventually(func() bool { return !client.connectionInitiated() }, 5*time.Second, 10*time.Millisecond)
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientRejectedUpgrade() {
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	// The server rejects the upgrade with a short response, which net/http would normally keep alive in the client
	// transport's idle pool. Each attempt uses a new transport, so those connections must be closed rather than left
	// open (along with their goroutines).
	var attempts, openConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		http.Error(rw, "unauthorized", http.StatusUnauthorized)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			openConns.Add(1)
		case http.StateClosed, http.StateHijacked:
			openConns.Add(-1)
		}
	}
	srv.Start()
	defer srv.Close()

	client := newTelemetryWebsocketClient(100*time.Millisecond, time.Hour, time.Second, func() string { return "" })
	client.fixedEndpoints = true
	client.endpoints = telemetryEndpoints{epList: []routeEndpoint{{Address: strings.Replace(srv.URL, "http://", "ws://", 1)}}}
	client.connectIfNotStarted()

	suite.Require().Eventually(func() bool { return attempts.Load() >= 3 }, 5*time.Second, 10*time.Millisecond)
	client.Close()
	suite.Require().Eventually(func() bool { return !client.connectionInitiated() }, 5*time.Second, 10*time.Millisecond)

	// The client must have closed every connection it opened.
	suite.Assert().Eventually(func() bool { return openConns.Load() == 0 }, 2*time.Second, 10*time.Millisecond)
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientEmptyMessageReconnects() {
	var connections atomic.Int32
	firstConnClosedByClient := make(chan bool, 1)
	secondConnResponse := make(chan []byte, 1)

	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		switch connections.Add(1) {
		case 1:
			// An empty message is a protocol error, the client should close the connection.
			if err := conn.Write(ctx, websocket.MessageBinary, []byte{}); err != nil {
				return
			}
			_, _, err := conn.Read(ctx)
			firstConnClosedByClient <- err != nil && ctx.Err() == nil
		case 2:
			// After reconnecting, the client should serve requests as normal.
			if err := conn.Write(ctx, websocket.MessageBinary, []byte{byte(telemetryCommandGetTelemetry)}); err != nil {
				return
			}
			_, msg, err := conn.Read(ctx)
			if err != nil {
				return
			}
			secondConnResponse <- msg
		}
	})
	defer srv.Close()

	client := newTelemetryWebsocketClient(100*time.Millisecond, time.Hour, time.Second, func() string { return "some_metric 1" })
	defer suite.closeTelemetryClient(client)
	client.fixedEndpoints = true
	client.endpoints = telemetryEndpoints{epList: []routeEndpoint{{Address: address}}}
	client.connectIfNotStarted()

	select {
	case closed := <-firstConnClosedByClient:
		suite.Assert().True(closed, "expected the client to close the connection after an empty message")
	case <-time.After(5 * time.Second):
		suite.T().Fatal("timed out waiting for the client to close the first connection")
	}

	select {
	case msg := <-secondConnResponse:
		suite.Assert().Equal(append([]byte{byte(telemetryStatusSuccess)}, []byte("some_metric 1")...), msg)
	case <-time.After(5 * time.Second):
		suite.T().Fatal("timed out waiting for the client to reconnect and respond")
	}
}

type capturedLogLine struct {
	level LogLevel
	line  string
}

type capturedLogs struct {
	lock  sync.Mutex
	lines []capturedLogLine
}

// captureLogs records the lines logged until the end of the test.
func (suite *UnitTestSuite) captureLogs() *capturedLogs {
	if globalTestLogger == nil {
		suite.T().Skip("Test logger is disabled")
	}

	logs := &capturedLogs{}
	globalTestLogger.capture.Store(new(func(level LogLevel, line string) {
		logs.lock.Lock()
		logs.lines = append(logs.lines, capturedLogLine{level: level, line: line})
		logs.lock.Unlock()
	}))
	suite.T().Cleanup(func() {
		globalTestLogger.capture.Store(nil)
	})

	return logs
}

// waitForLogLine waits for a line logged at level that contains all of substrs, and returns it.
func (suite *UnitTestSuite) waitForLogLine(logs *capturedLogs, level LogLevel, substrs ...string) string {
	var found string
	suite.Require().Eventually(func() bool {
		logs.lock.Lock()
		defer logs.lock.Unlock()
		for _, l := range logs.lines {
			if l.level != level {
				continue
			}
			matches := true
			for _, s := range substrs {
				if !strings.Contains(l.line, s) {
					matches = false
					break
				}
			}
			if matches {
				found = l.line
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "no %s line containing %q", logLevelToString(level), substrs)

	return found
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientLogsConnectedAndDisconnected() {
	logs := suite.captureLogs()

	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		_ = conn.Close(websocket.StatusGoingAway, "restarting")
	})
	defer srv.Close()

	client := newTelemetryWebsocketClient(100*time.Millisecond, time.Hour, time.Second, func() string { return "" })
	defer suite.closeTelemetryClient(client)
	client.fixedEndpoints = true
	client.endpoints = telemetryEndpoints{epList: []routeEndpoint{{Address: address}}}
	client.connectIfNotStarted()

	suite.waitForLogLine(logs, LogInfo,
		"Connected to app telemetry endpoint "+address+" (from the app telemetry endpoint setting)")
	suite.waitForLogLine(logs, LogInfo,
		"Disconnected from app telemetry endpoint "+address+" after ",
		": closed by server (StatusGoingAway: \"restarting\"); reconnecting in 100ms")
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientLogsDisconnectedOnPingFailure() {
	logs := suite.captureLogs()

	serverDone := make(chan struct{})
	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		// Never read from the connection, so pings are never answered.
		<-serverDone
	})
	defer srv.Close()
	defer close(serverDone)

	client := newTelemetryWebsocketClient(100*time.Millisecond, 20*time.Millisecond, 20*time.Millisecond, func() string { return "" })
	defer suite.closeTelemetryClient(client)
	client.fixedEndpoints = true
	client.endpoints = telemetryEndpoints{epList: []routeEndpoint{{Address: address}}}
	client.connectIfNotStarted()

	suite.waitForLogLine(logs, LogInfo,
		"Disconnected from app telemetry endpoint "+address+" after ", ": ping failed: ", "; reconnecting in ")
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientLogsConnectFailed() {
	logs := suite.captureLogs()

	// Get an address that nothing is listening on.
	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {})
	srv.Close()

	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	client := newTelemetryWebsocketClient(100*time.Millisecond, time.Hour, time.Second, func() string { return "" })
	defer suite.closeTelemetryClient(client)
	client.fixedEndpoints = true
	client.endpoints = telemetryEndpoints{epList: []routeEndpoint{{Address: address}}}
	client.connectIfNotStarted()

	suite.waitForLogLine(logs, LogWarn, "Failed to connect to app telemetry endpoint "+address+": ", "; retrying in 100ms")
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientLogsOffWhenEndpointRemoved() {
	logs := suite.captureLogs()

	var client *telemetryWebsocketClient
	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		// The cluster stops advertising the endpoint, then the connection closes.
		client.updateEndpoints(telemetryEndpoints{})
		_ = conn.Close(websocket.StatusNormalClosure, "")
	})
	defer srv.Close()

	client = newTelemetryWebsocketClient(100*time.Millisecond, time.Hour, time.Second, func() string { return "" })
	defer suite.closeTelemetryClient(client)
	client.endpoints = telemetryEndpoints{
		epList: []routeEndpoint{{Address: address}},
		auth:   PasswordAuthProvider{Username: "user", Password: "pass"},
	}
	client.connectIfNotStarted()

	suite.waitForLogLine(logs, LogInfo, "App telemetry is off: the cluster no longer advertises a telemetry endpoint")
	suite.Assert().Eventually(func() bool { return !client.connectionInitiated() }, 5*time.Second, 10*time.Millisecond)
}

// failingCredsAuthProvider fails to return credentials until fail is set to false.
type failingCredsAuthProvider struct {
	PasswordAuthProvider
	fail *atomic.Bool
}

func (a failingCredsAuthProvider) Credentials(req AuthCredsRequest) ([]UserPassPair, error) {
	if a.fail.Load() {
		return nil, errors.New("credential store unavailable")
	}
	return a.PasswordAuthProvider.Credentials(req)
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientRetriesWhenAuthHeaderFails() {
	logs := suite.captureLogs()

	serverDone := make(chan struct{})
	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		<-serverDone
	})
	defer srv.Close()
	defer close(serverDone)

	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	fail := &atomic.Bool{}
	fail.Store(true)
	client := newTelemetryWebsocketClient(100*time.Millisecond, time.Hour, time.Second, func() string { return "" })
	defer suite.closeTelemetryClient(client)
	client.endpoints = telemetryEndpoints{
		epList: []routeEndpoint{{Address: address}},
		auth: failingCredsAuthProvider{
			PasswordAuthProvider: PasswordAuthProvider{Username: "user", Password: "pass"},
			fail:                 fail,
		},
	}
	client.connectIfNotStarted()

	suite.waitForLogLine(logs, LogWarn, "Failed to connect to app telemetry endpoint "+address+
		": failed to create auth header: credential store unavailable; retrying in 100ms")

	fail.Store(false)
	suite.waitForLogLine(logs, LogInfo, "Connected to app telemetry endpoint "+address+" (from cluster config)")
}

func (suite *UnitTestSuite) TestTelemetryEndpointsGetAuthHeaderJWT() {
	suite.Run("token", func() {
		eps := telemetryEndpoints{auth: JWTAuthProvider{Token: "token"}}
		header, err := eps.getAuthHeader("ws://localhost:8091")
		suite.Require().NoError(err)
		suite.Assert().Equal("Bearer token", header.Get("Authorization"))
	})

	suite.Run("empty token", func() {
		eps := telemetryEndpoints{auth: JWTAuthProvider{}}
		_, err := eps.getAuthHeader("ws://localhost:8091")
		suite.Require().ErrorIs(err, errInvalidCredentials)
	})
}

func (suite *UnitTestSuite) TestTelemetryWebsocketClientSendsJWT() {
	authHeaderCh := make(chan string, 1)
	serverDone := make(chan struct{})
	srv, address := suite.newTelemetryTestServer(func(conn *websocket.Conn, r *http.Request) {
		select {
		case authHeaderCh <- r.Header.Get("Authorization"):
		default:
		}
		<-serverDone
	})
	defer srv.Close()
	defer close(serverDone)

	client := newTelemetryWebsocketClient(time.Second, time.Hour, time.Second, func() string { return "" })
	defer suite.closeTelemetryClient(client)
	client.endpoints = telemetryEndpoints{
		epList: []routeEndpoint{{Address: address}},
		auth:   JWTAuthProvider{Token: "token"},
	}
	client.connectIfNotStarted()

	select {
	case authHeader := <-authHeaderCh:
		suite.Assert().Equal("Bearer token", authHeader)
	case <-time.After(10 * time.Second):
		suite.T().Fatal("timed out waiting for the telemetry connection")
	}
}
