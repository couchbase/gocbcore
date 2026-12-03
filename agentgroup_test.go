package gocbcore

import (
	"crypto/x509"
	"errors"
	"sync"
	"time"
)

func (suite *StandardTestSuite) TestOpenBucketReturnsSameAgent() {
	config := suite.makeAgentGroupConfig(globalTestConfig)
	ag, err := suite.initAgentGroup(config)
	suite.Require().Nil(err, err)
	defer ag.Close()

	bucketName := globalTestConfig.BucketName

	err = ag.OpenBucket(bucketName)
	suite.Require().Nil(err, err)

	agent1 := ag.GetAgent(bucketName)
	suite.Require().NotNil(agent1)

	err = ag.OpenBucket(bucketName)
	suite.Require().Nil(err, err)

	agent2 := ag.GetAgent(bucketName)
	suite.Require().NotNil(agent2)

	suite.Assert().Same(agent1, agent2)
}

func (suite *StandardTestSuite) TestOpenBucketConcurrentReturnsSameAgent() {
	config := suite.makeAgentGroupConfig(globalTestConfig)
	ag, err := suite.initAgentGroup(config)
	suite.Require().Nil(err, err)
	defer ag.Close()

	bucketName := globalTestConfig.BucketName

	numGoroutines := 10
	errs := make([]error, numGoroutines)
	agents := make([]*Agent, numGoroutines)

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			errs[idx] = ag.OpenBucket(bucketName)
			agents[idx] = ag.GetAgent(bucketName)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < numGoroutines; i++ {
		suite.Require().Nil(errs[i], errs[i])
		suite.Require().NotNil(agents[i])
		suite.Assert().Same(agents[0], agents[i])
	}
}

// This test was added as part of GOCBC-1803 to ensure that we don't change our behavior in various invalid credential scenarios.
// It's not behavior that's explicitly specced for all test cases, but we should ensure we don't introduce untintentional changes.
func (suite *StandardTestSuite) TestAgentGroupWaitUntilReadyInvalidCredentials() {
	type testCase struct {
		name          string
		username      string
		password      string
		expectedError error
	}

	suite.EnsureSupportsFeature(TestFeatureCavesUnreliable)

	// This test purposefully triggers error cases.
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	var validUsername string
	{
		userPass, err := globalTestConfig.Authenticator.Credentials(AuthCredsRequest{})
		suite.Require().NoError(err)
		suite.Require().Len(userPass, 1)
		validUsername = userPass[0].Username
	}

	testCases := []testCase{
		{
			name:          "InvalidUser",
			username:      "i_dont_exist",
			password:      "this_is_a_password",
			expectedError: ErrAuthenticationFailure,
		},
		{
			name:     "EmptyCredentials",
			username: "",
			password: "",
			// SASL auth succeeds anonymously but CCCP polling fails with EACCESS, so WaitUntilReady times out with NotReadyRetryReason.
			// TBD whether we should improve this behaviour.
			expectedError: ErrUnambiguousTimeout,
		},
		{
			name:          "IncorrectPassword",
			username:      validUsername,
			password:      "this_is_a_wrong_password",
			expectedError: ErrAuthenticationFailure,
		},
		{
			name:          "ValidUserEmptyPassword",
			username:      validUsername,
			password:      "",
			expectedError: ErrAuthenticationFailure,
		},
		{
			name:          "InvalidUserEmptyPassword",
			username:      "i_dont_exist",
			password:      "",
			expectedError: ErrAuthenticationFailure,
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			cfg := makeAgentGroupConfig(globalTestConfig)
			cfg.SecurityConfig.Auth = PasswordAuthProvider{
				Username: tc.username,
				Password: tc.password,
			}
			ag, err := CreateAgentGroup(&cfg)
			suite.Require().NoError(err)
			defer ag.Close()
			s := suite.GetHarness()

			s.PushOp(ag.WaitUntilReady(time.Now().Add(5*time.Second), WaitUntilReadyOptions{}, func(result *WaitUntilReadyResult, err error) {
				s.Wrap(func() {
					if !errors.Is(err, tc.expectedError) {
						s.Fatalf("WaitUntilReady failed with unexpected error: %v", err)
					}
				})
			}))
			s.Wait(6)
		})
	}
}

// Ensures that ReconfigureSecurity keeps TLS enabled, with the root CAs already in use, when UseTLS is set without a
// TLSRootCAProvider. Validates fix for GOCBC-1900.
func (suite *UnitTestSuite) TestAgentGroupReconfigureSecurityUseTLSWithoutRootCAProvider() {
	// There is no server, so connections to it fail.
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	config := AgentGroupConfig{}
	suite.Require().NoError(config.FromConnStr("couchbases://127.0.0.1"))
	config.SecurityConfig.Auth = PasswordAuthProvider{Username: "app", Password: "old-password"}

	ag, err := CreateAgentGroup(&config)
	suite.Require().NoError(err)
	defer ag.Close()

	suite.Require().NoError(ag.OpenBucket("opened-before"))

	err = ag.ReconfigureSecurity(ReconfigureSecurityOptions{
		UseTLS:      true,
		Auth:        PasswordAuthProvider{Username: "app", Password: "new-password"},
		NoReconnect: true,
	})
	suite.Require().NoError(err)

	suite.Assert().True(ag.GetAgent("opened-before").IsSecure())

	ag.clusterAgent.connectionSettingsLock.Lock()
	clusterTLSConfig := ag.clusterAgent.tlsConfig
	ag.clusterAgent.connectionSettingsLock.Unlock()
	suite.Require().NotNil(clusterTLSConfig)
	suite.Assert().NotNil(clusterTLSConfig.Provider)

	suite.Require().NoError(ag.OpenBucket("opened-after"))
	suite.Assert().True(ag.GetAgent("opened-after").IsSecure())
}

// Ensures that AgentGroup.ReconfigureSecurity, when enabling TLS without a TLSRootCAProvider, uses the group's custom
// root CAs for the existing agents, the cluster agent and new agents alike. Validates fix for GOCBC-1900.
func (suite *UnitTestSuite) TestAgentGroupReconfigureSecurityUseTLSKeepsCustomRootCAProvider() {
	// There is no server, so connections to it fail.
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	customPool := x509.NewCertPool()

	type tCase struct {
		name             string
		useTLSAtCreation bool
	}

	testCases := []tCase{
		{
			name:             "EnablingTLS",
			useTLSAtCreation: false,
		},
		{
			name:             "ReenablingTLS",
			useTLSAtCreation: true,
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			connStr := "couchbase://127.0.0.1"
			if tc.useTLSAtCreation {
				connStr = "couchbases://127.0.0.1"
			}

			config := AgentGroupConfig{}
			suite.Require().NoError(config.FromConnStr(connStr))
			config.SecurityConfig.Auth = PasswordAuthProvider{Username: "app", Password: "password"}
			config.SecurityConfig.TLSRootCAProvider = func() *x509.CertPool { return customPool }

			ag, err := CreateAgentGroup(&config)
			suite.Require().NoError(err)
			defer ag.Close()

			suite.Require().NoError(ag.OpenBucket("opened-before"))

			if tc.useTLSAtCreation {
				suite.Require().NoError(ag.ReconfigureSecurity(ReconfigureSecurityOptions{
					UseTLS:      false,
					NoReconnect: true,
				}))
				suite.Require().False(ag.GetAgent("opened-before").IsSecure())
			}

			suite.Require().NoError(ag.ReconfigureSecurity(ReconfigureSecurityOptions{
				UseTLS:      true,
				NoReconnect: true,
			}))

			suite.Require().NoError(ag.OpenBucket("opened-after"))

			ag.clusterAgent.connectionSettingsLock.Lock()
			clusterTLSConfig := ag.clusterAgent.tlsConfig
			ag.clusterAgent.connectionSettingsLock.Unlock()
			suite.Require().NotNil(clusterTLSConfig)
			suite.Assert().Same(customPool, clusterTLSConfig.Provider())

			for _, bucket := range []string{"opened-before", "opened-after"} {
				agent := ag.GetAgent(bucket)
				suite.Assert().True(agent.IsSecure(), bucket)
				suite.Assert().Same(customPool, agentRootCAs(suite, agent), bucket)
			}
		})
	}
}

// Ensures that Agent.ReconfigureSecurity, when enabling TLS without a TLSRootCAProvider, uses the root CAs in use, or
// last in use if TLS was disabled, otherwise the default ones. Validates fix for GOCBC-1900.
func (suite *UnitTestSuite) TestAgentReconfigureSecurityUseTLSWithoutRootCAProvider() {
	// There is no server, so connections to it fail.
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	customPool := x509.NewCertPool()
	customProvider := func() *x509.CertPool { return customPool }

	type tCase struct {
		name             string
		useTLSAtCreation bool
		rootCAProvider   func() *x509.CertPool
		disableTLSFirst  bool
	}

	testCases := []tCase{
		{
			name:             "KeepsCustomRootCAProvider",
			useTLSAtCreation: true,
			rootCAProvider:   customProvider,
		},
		{
			name:             "KeepsDefaultRootCAProvider",
			useTLSAtCreation: true,
		},
		{
			name:             "KeepsCustomRootCAProviderAfterTLSDisabled",
			useTLSAtCreation: true,
			rootCAProvider:   customProvider,
			disableTLSFirst:  true,
		},
		{
			name:             "KeepsDefaultRootCAProviderAfterTLSDisabled",
			useTLSAtCreation: true,
			disableTLSFirst:  true,
		},
		{
			name:             "UsesCustomRootCAProviderWhenEnablingTLS",
			useTLSAtCreation: false,
			rootCAProvider:   customProvider,
		},
		{
			name:             "UsesDefaultRootCAProviderWhenEnablingTLS",
			useTLSAtCreation: false,
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			connStr := "couchbase://127.0.0.1/default"
			if tc.useTLSAtCreation {
				connStr = "couchbases://127.0.0.1/default"
			}

			config := AgentConfig{}
			suite.Require().NoError(config.FromConnStr(connStr))
			config.SecurityConfig.Auth = PasswordAuthProvider{Username: "app", Password: "password"}
			config.SecurityConfig.TLSRootCAProvider = tc.rootCAProvider

			agent, err := CreateAgent(&config)
			suite.Require().NoError(err)
			defer agent.Close()

			// The root CAs that should be in use once TLS is enabled: the custom ones, otherwise the ones in use at
			// creation. When TLS is disabled at creation without custom ones, the default ones are created later.
			var expectedRootCAs *x509.CertPool
			if tc.rootCAProvider != nil {
				expectedRootCAs = customPool
			} else if tc.useTLSAtCreation {
				expectedRootCAs = agentRootCAs(suite, agent)
			}

			if tc.disableTLSFirst {
				suite.Require().NoError(agent.ReconfigureSecurity(ReconfigureSecurityOptions{
					UseTLS:      false,
					NoReconnect: true,
				}))
				suite.Require().False(agent.IsSecure())
			}

			err = agent.ReconfigureSecurity(ReconfigureSecurityOptions{
				UseTLS:      true,
				NoReconnect: true,
			})
			suite.Require().NoError(err)
			suite.Assert().True(agent.IsSecure())

			rootCAs := agentRootCAs(suite, agent)
			if expectedRootCAs != nil {
				suite.Assert().Same(expectedRootCAs, rootCAs)
			} else {
				suite.Assert().NotNil(rootCAs)
				suite.Assert().NotSame(customPool, rootCAs)
			}
		})
	}
}

// agentRootCAs returns the root CAs trusted by the agent, failing the test if TLS is not enabled.
func agentRootCAs(suite *UnitTestSuite, agent *Agent) *x509.CertPool {
	agent.connectionSettingsLock.Lock()
	tlsConfig := agent.tlsConfig
	agent.connectionSettingsLock.Unlock()
	suite.Require().NotNil(tlsConfig)
	suite.Require().NotNil(tlsConfig.Provider)

	return tlsConfig.Provider()
}
