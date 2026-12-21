package gocbcore

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"
)

// startTestTLSPeer starts a TCP listener that hands each accepted connection to serve, and returns its address.
func startTestTLSPeer(suite *UnitTestSuite, serve func(net.Conn)) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	suite.Require().NoError(err)
	suite.T().Cleanup(func() {
		_ = ln.Close()
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()

	return ln.Addr().String()
}

// readUntilPeerCloses reads from conn until the peer closes it, and returns the error that ended the read.  The read
// gives up after 5 seconds, in which case the error is a timeout.
func readUntilPeerCloses(conn net.Conn) error {
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err := io.Copy(io.Discard, conn)
	return err
}

func isTimeoutError(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (suite *UnitTestSuite) TestDialMemdConnTLSHandshakeFailureClosesSocket() {
	peerErrCh := make(chan error, 1)
	addr := startTestTLSPeer(suite, func(conn net.Conn) {
		defer func() {
			_ = conn.Close()
		}()
		// Not a TLS server, so the client's handshake fails as soon as it reads this.
		_, _ = conn.Write([]byte("not a TLS server\n"))
		peerErrCh <- readUntilPeerCloses(conn)
	})

	_, err := dialMemdConn(context.Background(), routeEndpoint{Address: addr},
		&tls.Config{ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}, time.Now().Add(5*time.Second), 0, false)
	suite.Require().Error(err)

	peerErr := <-peerErrCh
	suite.Assert().False(isTimeoutError(peerErr), "the client did not close the socket: %v", peerErr)
}

func (suite *UnitTestSuite) TestDialMemdConnTLSHandshakeDeadline() {
	peerErrCh := make(chan error, 1)
	addr := startTestTLSPeer(suite, func(conn net.Conn) {
		defer func() {
			_ = conn.Close()
		}()
		// Accept the TCP connection but never answer the handshake.
		peerErrCh <- readUntilPeerCloses(conn)
	})

	start := time.Now()
	_, err := dialMemdConn(context.Background(), routeEndpoint{Address: addr},
		&tls.Config{ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}, time.Now().Add(100*time.Millisecond), 0, false)
	suite.Require().Error(err)
	suite.Assert().ErrorIs(err, context.DeadlineExceeded)
	suite.Assert().Less(time.Since(start), 2*time.Second)

	peerErr := <-peerErrCh
	suite.Assert().False(isTimeoutError(peerErr), "the client did not close the socket: %v", peerErr)
}

func (suite *UnitTestSuite) TestDialMemdConnTLSHandshakeCancelled() {
	peerErrCh := make(chan error, 1)
	addr := startTestTLSPeer(suite, func(conn net.Conn) {
		defer func() {
			_ = conn.Close()
		}()
		// Accept the TCP connection but never answer the handshake.
		peerErrCh <- readUntilPeerCloses(conn)
	})

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)

	start := time.Now()
	_, err := dialMemdConn(ctx, routeEndpoint{Address: addr},
		&tls.Config{ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}, time.Now().Add(time.Minute), 0, false)
	suite.Require().Error(err)
	suite.Assert().ErrorIs(err, context.Canceled)
	suite.Assert().Less(time.Since(start), 2*time.Second)

	peerErr := <-peerErrCh
	suite.Assert().False(isTimeoutError(peerErr), "the client did not close the socket: %v", peerErr)
}
