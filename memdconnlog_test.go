package gocbcore

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"time"

	"github.com/couchbase/gocbcore/v10/memd"
)

func (suite *UnitTestSuite) TestClassifyMemdConnectFailure() {
	type testCase struct {
		name     string
		stage    memdConnStage
		err      error
		expected memdConnFailCategory
	}

	// A real refused dial, as each platform reports the refusal with its own error code.
	_, refusedErr := net.Dial("tcp", closedTestAddress(suite))
	suite.Require().Error(refusedErr)

	testCases := []testCase{
		{
			name:     "dial timeout",
			stage:    memdConnStageTCP,
			err:      &net.OpError{Op: "dial", Err: os.ErrDeadlineExceeded},
			expected: memdConnFailConnectTimeout,
		},
		{
			name:     "bootstrap request timeout",
			stage:    memdConnStageHello,
			err:      &TimeoutError{InnerError: errAmbiguousTimeout},
			expected: memdConnFailConnectTimeout,
		},
		{
			name:     "timeout takes precedence over stage",
			stage:    memdConnStageSelectBucket,
			err:      &TimeoutError{InnerError: errAmbiguousTimeout},
			expected: memdConnFailConnectTimeout,
		},
		{
			name:  "connection refused",
			stage: memdConnStageTCP,
			err: wrapError(&memdDialError{Stage: memdConnStageTCP, InnerError: refusedErr},
				"check server ports and cluster encryption setting"),
			expected: memdConnFailConnectionRefused,
		},
		{
			name:     "certificate not trusted",
			stage:    memdConnStageTLS,
			err:      x509.UnknownAuthorityError{},
			expected: memdConnFailTLSFailure,
		},
		{
			name:     "TLS alert at hello",
			stage:    memdConnStageHello,
			err:      &net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")},
			expected: memdConnFailTLSFailure,
		},
		{
			name:     "closed by server at hello",
			stage:    memdConnStageHello,
			err:      io.EOF,
			expected: memdConnFailOther,
		},
		{
			name:     "authentication failure",
			stage:    memdConnStageAuth,
			err:      &KeyValueError{InnerError: errAuthenticationFailure, StatusCode: memd.StatusAuthError},
			expected: memdConnFailAuthenticationFailure,
		},
		{
			name:     "auth stage other error",
			stage:    memdConnStageAuth,
			err:      errors.New("no credentials"),
			expected: memdConnFailOther,
		},
		{
			name:     "select bucket no access",
			stage:    memdConnStageSelectBucket,
			err:      &KeyValueError{InnerError: errAuthenticationFailure, StatusCode: memd.StatusAccessError},
			expected: memdConnFailBucketNotAccessible,
		},
		{
			name:     "select bucket not found",
			stage:    memdConnStageSelectBucket,
			err:      errBucketNotFound,
			expected: memdConnFailBucketNotOnNode,
		},
		{
			name:     "dcp stage error",
			stage:    memdConnStageDCP,
			err:      errors.New("dcp control failed"),
			expected: memdConnFailOther,
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			suite.Assert().Equal(tc.expected, classifyMemdConnectFailure(tc.stage, tc.err))
		})
	}
}

func (suite *UnitTestSuite) TestMemdConnectFailureCause() {
	noAccess := &KeyValueError{InnerError: errAuthenticationFailure, StatusCode: memd.StatusAccessError}
	timeout := &TimeoutError{InnerError: errAmbiguousTimeout}
	reset := &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}
	tlsAlert := &net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")}

	type testCase struct {
		name     string
		err      error
		readErr  error
		expected error
	}

	testCases := []testCase{
		{name: "server response kept after a reset", err: noAccess, readErr: reset, expected: noAccess},
		{name: "timeout kept after a reset", err: timeout, readErr: reset, expected: timeout},
		{name: "request in flight when the socket closed", err: io.EOF, readErr: tlsAlert, expected: tlsAlert},
		{name: "request in flight when the SDK closed the socket", err: errSocketClosedByClient, readErr: tlsAlert,
			expected: tlsAlert},
		{name: "request sent after the client closed", err: errMemdClientClosed, readErr: tlsAlert, expected: tlsAlert},
		{name: "TLS write after the connection closed", err: net.ErrClosed, readErr: tlsAlert, expected: tlsAlert},
		{name: "socket write failed", err: &net.OpError{Op: "write", Err: errors.New("broken pipe")}, readErr: tlsAlert,
			expected: tlsAlert},
		{name: "read loop still running", err: io.EOF, readErr: nil, expected: io.EOF},
		{name: "server closed the socket", err: io.EOF, readErr: io.EOF, expected: io.EOF},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			suite.Assert().Equal(tc.expected, memdConnectFailureCause(tc.err, tc.readErr))
		})
	}
}

func (suite *UnitTestSuite) TestFormatMemdConnDuration() {
	suite.Assert().Equal("523µs", formatMemdConnDuration(523*time.Microsecond+400*time.Nanosecond))
	suite.Assert().Equal("38.1ms", formatMemdConnDuration(38*time.Millisecond+123*time.Microsecond))
	suite.Assert().Equal("2.51s", formatMemdConnDuration(2513*time.Millisecond))
	suite.Assert().Equal("54m18s", formatMemdConnDuration(54*time.Minute+18*time.Second+300*time.Millisecond))
	suite.Assert().Equal("3h2m0s", formatMemdConnDuration(3*time.Hour+2*time.Minute))
}

// newTestEndedMemdClient returns a running memdClient that is ready for operations, so its end is logged.
func newTestEndedMemdClient(inTopology bool) (*memdClient, *blockingMemdConn) {
	conn := newBlockingMemdConn()
	client := newTestMemdClient(true)
	client.conn = conn
	client.connID = "testclient/0000000000000001"
	client.bucket = "default"
	client.inTopology = func() bool { return inTopology }
	client.run()
	client.markReady(func() {})
	return client, conn
}

func (suite *UnitTestSuite) waitForMemdClientClose(client *memdClient) {
	select {
	case <-client.CloseNotify():
	case <-time.After(5 * time.Second):
		suite.FailNow("client did not close")
	}
}

func (suite *UnitTestSuite) TestMemdConnEndedLogging() {
	// These cases log warnings on purpose. Captured lines keep their original level.
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	type testCase struct {
		name       string
		inTopology bool
		end        func(*memdClient, *blockingMemdConn)
		level      LogLevel
		expected   []string
		// absent must not appear in the line found.
		absent []string
	}

	testCases := []testCase{
		{
			name:       "closed by server",
			inTopology: true,
			end: func(_ *memdClient, conn *blockingMemdConn) {
				conn.simulateServerSocketClose()
			},
			level: LogWarn,
			expected: []string{
				"KV connection to 127.0.0.1:11210 for bucket [default], local 127.0.0.1:0, id testclient/0000000000000001, " +
					"disconnected unexpectedly after ",
				": closed by server",
			},
			absent: []string{"topology"},
		},
		{
			name:       "closed by server for a node no longer in the topology",
			inTopology: false,
			end: func(_ *memdClient, conn *blockingMemdConn) {
				conn.simulateServerSocketClose()
			},
			level:    LogInfo,
			expected: []string{"disconnected unexpectedly", ": closed by server; node is no longer in the topology"},
		},
		{
			name:       "closed by the SDK after an error",
			inTopology: true,
			end: func(client *memdClient, _ *blockingMemdConn) {
				_ = client.closeWithReason(memdCloseReason{description: "write failed", err: errors.New("broken pipe")})
			},
			level:    LogWarn,
			expected: []string{"disconnected unexpectedly", ": write failed: broken pipe"},
		},
		{
			name:       "planned close",
			inTopology: false,
			end: func(client *memdClient, _ *blockingMemdConn) {
				_ = client.closeWithReason(memdCloseReason{planned: true, description: "node removed in revision 1.42"})
			},
			level: LogInfo,
			expected: []string{
				"Closed KV connection to 127.0.0.1:11210 for bucket [default], local 127.0.0.1:0, " +
					"id testclient/0000000000000001, after ",
				": node removed in revision 1.42",
			},
		},
		{
			name:       "server closes after the SDK decided to close",
			inTopology: true,
			end: func(client *memdClient, conn *blockingMemdConn) {
				client.setCloseReason(memdCloseReason{planned: true, description: "agent closing"})
				conn.simulateServerSocketClose()
			},
			level:    LogInfo,
			expected: []string{"Closed KV connection", ": agent closing"},
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			logs := suite.captureLogs()
			client, conn := newTestEndedMemdClient(tc.inTopology)

			tc.end(client, conn)
			suite.waitForMemdClientClose(client)

			line := suite.waitForLogLine(logs, tc.level, tc.expected...)
			for _, absent := range tc.absent {
				suite.Assert().NotContains(line, absent)
			}
		})
	}
}

func (suite *UnitTestSuite) TestMemdConnEndedNotLoggedBeforeReady() {
	logs := suite.captureLogs()
	conn := newBlockingMemdConn()
	client := newTestMemdClient(true)
	client.conn = conn
	client.run()

	conn.simulateServerSocketClose()
	suite.waitForMemdClientClose(client)

	suite.assertNoLogLine(logs, "KV connection")
	suite.Assert().False(client.markReady(func() {}))
}

// fakeMemdServerOptions controls how the fake memd server answers bootstrap requests.
type fakeMemdServerOptions struct {
	tlsConfig *tls.Config
	// selectBucketStatus is the status returned for select bucket.
	selectBucketStatus memd.StatusCode
	// closeImmediately closes each connection as soon as it is accepted.
	closeImmediately bool
	// noResponses accepts connections but never answers.
	noResponses bool
}

// startFakeMemdServer starts a server that answers enough of bootstrap for a connection to become ready, and returns
// its address.
func (suite *UnitTestSuite) startFakeMemdServer(opts fakeMemdServerOptions) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	suite.Require().NoError(err)
	if opts.tlsConfig != nil {
		ln = tls.NewListener(ln, opts.tlsConfig)
	}
	suite.T().Cleanup(func() {
		_ = ln.Close()
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeMemdConn(conn, opts)
		}
	}()

	return ln.Addr().String()
}

func serveFakeMemdConn(conn net.Conn, opts fakeMemdServerOptions) {
	defer func() {
		_ = conn.Close()
	}()

	if opts.closeImmediately {
		return
	}

	if tlsConn, ok := conn.(*tls.Conn); ok {
		if err := tlsConn.Handshake(); err != nil {
			// Keep the socket open until the client goes away, so it reads the alert rather than a reset.  Reads on
			// tlsConn return the handshake error at once, so read the raw socket instead.
			rawConn := tlsConn.NetConn()
			_ = rawConn.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, _ = io.Copy(io.Discard, rawConn)
			return
		}
	}

	if opts.noResponses {
		_, _ = io.Copy(io.Discard, conn)
		return
	}

	memdConn := memd.NewConn(conn)
	for {
		req, _, err := memdConn.ReadPacket()
		if err != nil {
			return
		}

		status := memd.StatusSuccess
		switch req.Command {
		case memd.CmdGetErrorMap:
			status = memd.StatusUnknownCommand
		case memd.CmdSelectBucket:
			status = opts.selectBucketStatus
		}

		err = memdConn.WritePacket(&memd.Packet{
			Magic:   memd.CmdMagicRes,
			Command: req.Command,
			Opaque:  req.Opaque,
			Status:  status,
		})
		if err != nil {
			return
		}
	}
}

func newTestMemdDialer(bucket string) *memdClientDialerComponent {
	return &memdClientDialerComponent{
		kvConnectTimeout:  5 * time.Second,
		serverWaitTimeout: 5 * time.Second,
		clientID:          "testclient",
		serverFailures:    make(map[string]time.Time),
		bootstrapProps:    bootstrapProps{Bucket: bucket},
		// Skip fetching a config during bootstrap.
		configApplied: 1,
	}
}

type testMemdDialOptions struct {
	bucket    string
	attempt   int
	notInTopo bool
	tlsConfig *dynTLSConfig
	cancelSig chan struct{}
}

func dialTestMemd(addr string, opts testMemdDialOptions) (*memdClient, error) {
	cancelSig := opts.cancelSig
	if cancelSig == nil {
		cancelSig = make(chan struct{})
	}

	inTopology := func() bool { return !opts.notInTopo }
	return newTestMemdDialer(opts.bucket).SlowDialMemdClient(cancelSig, routeEndpoint{Address: addr}, opts.attempt, inTopology,
		opts.tlsConfig, func() (AuthProvider, error) { return nil, nil }, nil,
		func(_ *memdQResponse, req *memdQRequest, err error) (bool, error) {
			// Mirror the translation the kv mux applies to bootstrap responses.
			return false, translateMemdError(err, req)
		}, nil)
}

func closedTestAddress(suite *UnitTestSuite) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	suite.Require().NoError(err)
	addr := ln.Addr().String()
	suite.Require().NoError(ln.Close())
	return addr
}

func generateTestServerCert(suite *UnitTestSuite) tls.Certificate {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	suite.Require().NoError(err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	suite.Require().NoError(err)

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func (suite *UnitTestSuite) TestMemdConnectLogging() {
	// These cases log warnings on purpose. Captured lines keep their original level.
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	cert := generateTestServerCert(suite)
	insecureTLS := &dynTLSConfig{BaseConfig: &tls.Config{InsecureSkipVerify: true}} //nolint:gosec // test server

	type testCase struct {
		name     string
		addr     func() string
		dialOpts testMemdDialOptions
		connects bool
		level    LogLevel
		expected []string
		// absent must not appear in the line found.
		absent []string
	}

	testCases := []testCase{
		{
			name:     "connected",
			addr:     func() string { return suite.startFakeMemdServer(fakeMemdServerOptions{}) },
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 2},
			connects: true,
			level:    LogInfo,
			expected: []string{"Connected to KV 127.0.0.1:", " (non-TLS) for bucket [default], local 127.0.0.1:",
				", id testclient/", ", attempt 2 in "},
		},
		{
			name:     "connected without a bucket",
			addr:     func() string { return suite.startFakeMemdServer(fakeMemdServerOptions{}) },
			dialOpts: testMemdDialOptions{attempt: 1},
			connects: true,
			level:    LogInfo,
			expected: []string{"Connected to KV 127.0.0.1:", " (non-TLS), local 127.0.0.1:", ", attempt 1 in "},
			absent:   []string{"bucket"},
		},
		{
			name: "connected with TLS",
			addr: func() string {
				return suite.startFakeMemdServer(fakeMemdServerOptions{
					tlsConfig: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
				})
			},
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 1, tlsConfig: insecureTLS},
			connects: true,
			level:    LogInfo,
			expected: []string{"Connected to KV 127.0.0.1:", " (TLS 1.3, TLS_", ") for bucket [default], local "},
		},
		{
			name:     "connection refused",
			addr:     func() string { return closedTestAddress(suite) },
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 3},
			level:    LogWarn,
			expected: []string{"Failed to connect to KV 127.0.0.1:", " (non-TLS) for bucket [default], attempt 3 after ",
				", at stage tcp: ConnectionRefused (", "); retrying in 5s"},
			absent: []string{"local", " id ", "topology"},
		},
		{
			name:     "connection refused for a node no longer in the topology",
			addr:     func() string { return closedTestAddress(suite) },
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 1, notInTopo: true},
			level:    LogInfo,
			expected: []string{"Failed to connect to KV", "at stage tcp: ConnectionRefused",
				"); node is no longer in the topology"},
			absent: []string{"retrying"},
		},
		{
			name:     "closed by server during hello",
			addr:     func() string { return suite.startFakeMemdServer(fakeMemdServerOptions{closeImmediately: true}) },
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 1},
			level:    LogWarn,
			expected: []string{"Failed to connect to KV", ", local 127.0.0.1:", ", id testclient/",
				", at stage hello: Other ("},
		},
		{
			name: "bucket not on node",
			addr: func() string {
				return suite.startFakeMemdServer(fakeMemdServerOptions{selectBucketStatus: memd.StatusKeyNotFound})
			},
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 1},
			level:    LogDebug,
			expected: []string{"Failed to connect to KV", "at stage select_bucket: BucketNotOnNode"},
		},
		{
			name: "bucket not accessible",
			addr: func() string {
				return suite.startFakeMemdServer(fakeMemdServerOptions{selectBucketStatus: memd.StatusAccessError})
			},
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 1},
			level:    LogWarn,
			expected: []string{"Failed to connect to KV", "at stage select_bucket: BucketNotAccessible"},
		},
		{
			name: "server certificate not trusted",
			addr: func() string {
				return suite.startFakeMemdServer(fakeMemdServerOptions{
					tlsConfig: &tls.Config{Certificates: []tls.Certificate{cert}},
				})
			},
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 1, tlsConfig: &dynTLSConfig{
				BaseConfig: &tls.Config{},
				Provider:   x509.NewCertPool,
			}},
			level: LogWarn,
			expected: []string{"Failed to connect to KV", " (TLS) for bucket [default], local 127.0.0.1:",
				", at stage tls: TlsFailure (", "certificate"},
			absent: []string{" id "},
		},
		{
			name: "client certificate rejected after a TLS 1.3 handshake",
			addr: func() string {
				return suite.startFakeMemdServer(fakeMemdServerOptions{
					tlsConfig: &tls.Config{
						Certificates: []tls.Certificate{cert},
						ClientAuth:   tls.RequireAnyClientCert,
						MinVersion:   tls.VersionTLS13,
					},
				})
			},
			dialOpts: testMemdDialOptions{bucket: "default", attempt: 1, tlsConfig: insecureTLS},
			level:    LogWarn,
			expected: []string{"Failed to connect to KV", ", at stage hello: TlsFailure (", "certificate required"},
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			addr := tc.addr()
			logs := suite.captureLogs()

			client, err := dialTestMemd(addr, tc.dialOpts)
			if tc.connects {
				suite.Require().NoError(err)
				suite.T().Cleanup(func() {
					_ = client.closeWithReason(memdCloseReason{planned: true, description: "test finished"})
				})
			} else {
				suite.Require().Error(err)
			}

			line := suite.waitForLogLine(logs, tc.level, tc.expected...)
			for _, absent := range tc.absent {
				suite.Assert().NotContains(line, absent)
			}
		})
	}
}

func (suite *UnitTestSuite) TestMemdConnectAbandonedNotLogged() {
	addr := suite.startFakeMemdServer(fakeMemdServerOptions{noResponses: true})
	logs := suite.captureLogs()

	cancelSig := make(chan struct{})
	time.AfterFunc(100*time.Millisecond, func() {
		close(cancelSig)
	})

	_, err := dialTestMemd(addr, testMemdDialOptions{bucket: "default", attempt: 1, cancelSig: cancelSig})
	suite.Require().ErrorIs(err, ErrRequestCanceled)

	suite.assertNoLogLine(logs, "Failed to connect to KV")
	suite.assertNoLogLine(logs, "Connected to KV")
}
