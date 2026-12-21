package gocbcore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"syscall"
	"time"

	"github.com/couchbase/gocbcore/v10/memd"
)

// memdConnStage is how far a KV connection attempt got before it failed.
type memdConnStage string

const (
	memdConnStageTCP          memdConnStage = "tcp"
	memdConnStageTLS          memdConnStage = "tls"
	memdConnStageHello        memdConnStage = "hello"
	memdConnStageAuth         memdConnStage = "auth"
	memdConnStageSelectBucket memdConnStage = "select_bucket"
	memdConnStageDCP          memdConnStage = "dcp"
)

// memdConnFailCategory is the category of a failed KV connection attempt.
type memdConnFailCategory string

const (
	memdConnFailConnectTimeout        memdConnFailCategory = "ConnectTimeout"
	memdConnFailConnectionRefused     memdConnFailCategory = "ConnectionRefused"
	memdConnFailTLSFailure            memdConnFailCategory = "TlsFailure"
	memdConnFailAuthenticationFailure memdConnFailCategory = "AuthenticationFailure"
	memdConnFailBucketNotAccessible   memdConnFailCategory = "BucketNotAccessible"
	memdConnFailBucketNotOnNode       memdConnFailCategory = "BucketNotOnNode"
	memdConnFailOther                 memdConnFailCategory = "Other"
)

// classifyMemdConnectFailure returns the category of a connection attempt that failed at stage with err.
func classifyMemdConnectFailure(stage memdConnStage, err error) memdConnFailCategory {
	if isConnectTimeout(err) {
		return memdConnFailConnectTimeout
	}
	if isConnectionRefused(err) {
		return memdConnFailConnectionRefused
	}

	switch stage {
	case memdConnStageTLS:
		return memdConnFailTLSFailure
	case memdConnStageHello:
		// With TLS 1.3 the server checks the client certificate after the client considers the handshake
		// complete, so a rejection arrives as an alert when HELLO's response is read.
		if isRemoteTLSAlert(err) {
			return memdConnFailTLSFailure
		}
	case memdConnStageAuth:
		if errors.Is(err, ErrAuthenticationFailure) {
			return memdConnFailAuthenticationFailure
		}
	case memdConnStageSelectBucket:
		// Select bucket reports NOT_FOUND as a bucket not found error.
		if errors.Is(err, ErrBucketNotFound) {
			return memdConnFailBucketNotOnNode
		}
		// NO_ACCESS is translated to an authentication failure, but by this stage the credentials were accepted.
		if isErrorStatus(err, memd.StatusAccessError) || errors.Is(err, ErrAuthenticationFailure) {
			return memdConnFailBucketNotAccessible
		}
	}

	return memdConnFailOther
}

// wsaeconnrefused is the Winsock error code for a refused connection.  The syscall package does not define it.
const wsaeconnrefused syscall.Errno = 10061

// isConnectionRefused reports whether err is the server actively refusing a TCP connection.  Windows reports this with
// the Winsock error code, which is a different value from syscall.ECONNREFUSED.
func isConnectionRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || (runtime.GOOS == "windows" && errors.Is(err, wsaeconnrefused))
}

func isConnectTimeout(err error) bool {
	if errors.Is(err, ErrTimeout) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}

	netErr, ok := errors.AsType[net.Error](err)
	return ok && netErr.Timeout()
}

// isRemoteTLSAlert reports whether err is a TLS alert sent by the server.  crypto/tls reports these as a
// net.OpError with Op "remote error", wrapping an unexported alert type.
func isRemoteTLSAlert(err error) bool {
	opErr, ok := errors.AsType[*net.OpError](err)
	return ok && opErr.Op == "remote error"
}

// memdConnDetails identifies a KV connection in log lines.
type memdConnDetails struct {
	remoteAddress string
	// localAddress is empty when the attempt failed before TCP connected.  connID is also empty when it failed during
	// TLS, as the server only learns the ID from HELLO.
	localAddress string
	connID       string
	// bucket is empty for cluster-level (GCCCP) connections.
	bucket string
	useTLS bool
}

func (d memdConnDetails) remote() string {
	return maybeRedactSystemData(d.remoteAddress)
}

func (d memdConnDetails) forBucket() string {
	if d.bucket == "" {
		return ""
	}
	return fmt.Sprintf(" for bucket [%s]", maybeRedactMetaData(d.bucket))
}

func (d memdConnDetails) localAndID() string {
	if d.localAddress == "" {
		return ""
	}
	if d.connID == "" {
		return fmt.Sprintf(", local %s", maybeRedactSystemData(d.localAddress))
	}
	return fmt.Sprintf(", local %s, id %s", maybeRedactSystemData(d.localAddress), d.connID)
}

func (d memdConnDetails) tlsUsage() string {
	if d.useTLS {
		return "TLS"
	}
	return "non-TLS"
}

func describeTLSState(state *tls.ConnectionState) string {
	return fmt.Sprintf("%s, %s", tls.VersionName(state.Version), tls.CipherSuiteName(state.CipherSuite))
}

// logMemdConnected logs a connection becoming ready for operations.  tlsState is nil when TLS is not in use.
func logMemdConnected(d memdConnDetails, tlsState *tls.ConnectionState, attempt int, took time.Duration) {
	tlsDesc := d.tlsUsage()
	if tlsState != nil {
		tlsDesc = describeTLSState(tlsState)
	}

	logInfof("Connected to KV %s (%s)%s%s, attempt %d in %s",
		d.remote(), tlsDesc, d.forBucket(), d.localAndID(), attempt, formatMemdConnDuration(took))
}

// logMemdConnectFailed logs a connection attempt that failed before the connection was ready for operations.  retryIn is
// how long until the next attempt, which is only made while the node is in the topology.
func logMemdConnectFailed(d memdConnDetails, attempt int, took time.Duration, stage memdConnStage, err error, inTopology bool,
	retryIn time.Duration) {
	category := classifyMemdConnectFailure(stage, err)

	level := LogWarn
	if category == memdConnFailBucketNotOnNode {
		// Expected at bootstrap, when a seed node does not run KV or does not yet host the bucket.
		level = LogDebug
	} else if !inTopology {
		level = LogInfo
	}

	logExf(level, 0, "Failed to connect to KV %s (%s)%s%s, attempt %d after %s, at stage %s: %s (%s); %s",
		d.remote(), d.tlsUsage(), d.forBucket(), d.localAndID(), attempt, formatMemdConnDuration(took), stage, category,
		maybeRedactSystemData(err), describeNextMemdConnectAttempt(inTopology, retryIn))
}

func describeNextMemdConnectAttempt(inTopology bool, retryIn time.Duration) string {
	switch {
	case !inTopology:
		return "node is no longer in the topology"
	case retryIn <= 0:
		return "retrying now"
	default:
		return "retrying in " + formatMemdConnDuration(retryIn)
	}
}

// memdCloseReason records why a connection that was ready for operations ended.
type memdCloseReason struct {
	// planned is true when the SDK decided to close the connection, false for an unexpected disconnect.
	planned     bool
	description string
	err         error
}

func (r memdCloseReason) String() string {
	switch {
	case r.err == nil:
		return r.description
	case r.description == "":
		return maybeRedactSystemData(r.err)
	default:
		return fmt.Sprintf("%s: %s", r.description, maybeRedactSystemData(r.err))
	}
}

// logMemdConnEnded logs the end of a connection that was ready for operations.
func logMemdConnEnded(d memdConnDetails, upFor time.Duration, reason memdCloseReason, inTopology bool) {
	if reason.planned {
		logInfof("Closed KV connection to %s%s%s, after %s: %s",
			d.remote(), d.forBucket(), d.localAndID(), formatMemdConnDuration(upFor), reason)
		return
	}

	level := LogWarn
	topology := ""
	if !inTopology {
		level = LogInfo
		topology = "; node is no longer in the topology"
	}

	logExf(level, 0, "KV connection to %s%s%s, disconnected unexpectedly after %s: %s%s",
		d.remote(), d.forBucket(), d.localAndID(), formatMemdConnDuration(upFor), reason, topology)
}

// formatMemdConnDuration rounds d to a precision that suits its size, e.g. 523µs, 38.1ms, 2.51s or 54m18s.
func formatMemdConnDuration(d time.Duration) string {
	switch {
	case d < time.Millisecond:
		return d.Round(time.Microsecond).String()
	case d < time.Second:
		return d.Round(100 * time.Microsecond).String()
	case d < time.Minute:
		return d.Round(10 * time.Millisecond).String()
	default:
		return d.Round(time.Second).String()
	}
}
