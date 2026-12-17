package gocbcore

import (
	"bytes"
	"log"
	"slices"
	"strings"
	"sync"
	"time"
)

type capturedLogLine struct {
	level LogLevel
	line  string
}

type capturedLogs struct {
	lock  sync.Mutex
	lines []capturedLogLine
}

// captureLogs records the lines logged from now until the end of the test, replacing any earlier capture.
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
			if l.level == level && containsAll(l.line, substrs) {
				found = l.line
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "no %s line containing %q", logLevelToString(level), substrs)

	return found
}

// assertNoLogLine asserts that no line containing all of substrs has been logged so far, at any level.
func (suite *UnitTestSuite) assertNoLogLine(logs *capturedLogs, substrs ...string) {
	logs.lock.Lock()
	defer logs.lock.Unlock()
	for _, l := range logs.lines {
		if containsAll(l.line, substrs) {
			suite.Assert().Failf("unexpected log line", "%s line containing %q: %s", logLevelToString(l.level), substrs, l.line)
		}
	}
}

func containsAll(s string, substrs []string) bool {
	return !slices.ContainsFunc(substrs, func(substr string) bool {
		return !strings.Contains(s, substr)
	})
}

func (suite *UnitTestSuite) TestLogRedaction() {
	var logs bytes.Buffer
	gologger := log.New(&logs, "", 0)
	sdklogger := defaultLogger{
		GoLogger: gologger,
		Level:    LogDebug,
	}

	if suite.Assert().NoError(sdklogger.Log(LogDebug, 1, "%s", redactUserData("sensitive user data"))) {
		suite.Assert().Equal("<ud>sensitive user data</ud>\n", logs.String())
	}

	logs.Reset()

	if suite.Assert().NoError(sdklogger.Log(LogDebug, 1, "%s", redactMetaData("sensitive meta data"))) {
		suite.Assert().Equal("<md>sensitive meta data</md>\n", logs.String())
	}

	logs.Reset()

	if suite.Assert().NoError(sdklogger.Log(LogDebug, 1, "%s", redactSystemData("sensitive system data"))) {
		suite.Assert().Equal("<sd>sensitive system data</sd>\n", logs.String())
	}
}
