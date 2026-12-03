package gocbcore

import "crypto/x509"

func (suite *UnitTestSuite) TestAuthProviderDefaultSaslMechanisms() {
	type testCase struct {
		name         string
		tlsEnabled   bool
		authProvider AuthProvider
		expected     []AuthMechanism
	}

	testCases := []testCase{
		{
			name:         "PasswordAuthProviderNoTLS",
			tlsEnabled:   false,
			authProvider: PasswordAuthProvider{"username", "password"},
			expected:     []AuthMechanism{ScramSha512AuthMechanism, ScramSha256AuthMechanism, ScramSha1AuthMechanism},
		},
		{
			name:         "PasswordAuthProviderTLS",
			tlsEnabled:   true,
			authProvider: PasswordAuthProvider{"username", "password"},
			expected:     []AuthMechanism{PlainAuthMechanism},
		},
		{
			name:         "CertificateAuthenticator",
			tlsEnabled:   true,
			authProvider: CertificateAuthenticator{},
			// CertificateAuthenticator does not declare any default mechanisms, so authMechanismsFromConfig
			// will return the global TLS default
			expected: []AuthMechanism{PlainAuthMechanism},
		},
		{
			name:         "JWTAuthProvider",
			tlsEnabled:   true,
			authProvider: JWTAuthProvider{"token"},
			expected:     []AuthMechanism{OAuthBearerAuthMechanism},
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			suite.Assert().Equal(tc.expected, authMechanismsFromConfig(tc.authProvider, nil, tc.tlsEnabled))
		})
	}
}

// reconfigureSecurityMechsTestAgent abstracts over Agent and DCPAgent so that the same ReconfigureSecurity
// test cases can be run against both.
type reconfigureSecurityMechsTestAgent struct {
	reconfigure func(opts ReconfigureSecurityOptions) error
	mechs       func() (agentMechs []AuthMechanism, kvMuxMechs []AuthMechanism)
	close       func()
}

func (suite *UnitTestSuite) TestReconfigureSecurityAuthMechanisms() {
	// The agents point at unreachable addresses, so they will log warnings about failing to connect.
	globalTestLogger.SuppressWarnings(true)
	defer globalTestLogger.SuppressWarnings(false)

	scramMechs := []AuthMechanism{ScramSha512AuthMechanism, ScramSha256AuthMechanism, ScramSha1AuthMechanism}
	plainMechs := []AuthMechanism{PlainAuthMechanism}
	rootCAProvider := func() *x509.CertPool { return x509.NewCertPool() }

	type step struct {
		opts     ReconfigureSecurityOptions
		expected []AuthMechanism
	}

	type testCase struct {
		name          string
		createTLS     bool
		createMechs   []AuthMechanism
		createAuth    AuthProvider
		expectedStart []AuthMechanism
		steps         []step
	}

	testCases := []testCase{
		{
			name:          "DefaultMechsTLSToNonTLSToTLS",
			createTLS:     true,
			expectedStart: plainMechs,
			steps: []step{
				{opts: ReconfigureSecurityOptions{UseTLS: false}, expected: scramMechs},
				{opts: ReconfigureSecurityOptions{UseTLS: true, TLSRootCAProvider: rootCAProvider}, expected: plainMechs},
			},
		},
		{
			name:          "DefaultMechsNonTLSToTLSToNonTLS",
			createTLS:     false,
			expectedStart: scramMechs,
			steps: []step{
				{opts: ReconfigureSecurityOptions{UseTLS: true, TLSRootCAProvider: rootCAProvider}, expected: plainMechs},
				{opts: ReconfigureSecurityOptions{UseTLS: false}, expected: scramMechs},
			},
		},
		{
			name:          "UserMechsFromCreateKeptAcrossTLSToggle",
			createTLS:     true,
			createMechs:   []AuthMechanism{ScramSha256AuthMechanism},
			expectedStart: []AuthMechanism{ScramSha256AuthMechanism},
			steps: []step{
				{opts: ReconfigureSecurityOptions{UseTLS: false}, expected: []AuthMechanism{ScramSha256AuthMechanism}},
				{opts: ReconfigureSecurityOptions{UseTLS: true, TLSRootCAProvider: rootCAProvider}, expected: []AuthMechanism{ScramSha256AuthMechanism}},
			},
		},
		{
			name:          "UserMechsFromReconfigureKeptAcrossTLSToggle",
			createTLS:     true,
			expectedStart: plainMechs,
			steps: []step{
				{
					opts: ReconfigureSecurityOptions{
						UseTLS:            true,
						TLSRootCAProvider: rootCAProvider,
						AuthMechanisms:    []AuthMechanism{ScramSha512AuthMechanism},
					},
					expected: []AuthMechanism{ScramSha512AuthMechanism},
				},
				{opts: ReconfigureSecurityOptions{UseTLS: false}, expected: []AuthMechanism{ScramSha512AuthMechanism}},
			},
		},
		{
			name:          "NewAuthProviderUsesItsDefaultMechs",
			createTLS:     true,
			expectedStart: plainMechs,
			steps: []step{
				{
					opts: ReconfigureSecurityOptions{
						UseTLS:            true,
						TLSRootCAProvider: rootCAProvider,
						Auth:              JWTAuthProvider{"token"},
					},
					expected: []AuthMechanism{OAuthBearerAuthMechanism},
				},
			},
		},
	}

	agentTypes := map[string]func(securityConfig SecurityConfig) reconfigureSecurityMechsTestAgent{
		"Agent": func(securityConfig SecurityConfig) reconfigureSecurityMechsTestAgent {
			agent, err := CreateAgent(&AgentConfig{
				SeedConfig: SeedConfig{
					MemdAddrs: []string{"127.0.0.1:1"},
					HTTPAddrs: []string{"127.0.0.1:2"},
				},
				SecurityConfig: securityConfig,
			})
			suite.Require().NoError(err)

			return reconfigureSecurityMechsTestAgent{
				reconfigure: agent.ReconfigureSecurity,
				mechs: func() ([]AuthMechanism, []AuthMechanism) {
					agent.connectionSettingsLock.Lock()
					defer agent.connectionSettingsLock.Unlock()
					return agent.authMechanisms, agent.kvMux.getState().authMechanisms
				},
				close: func() { _ = agent.Close() },
			}
		},
		"DCPAgent": func(securityConfig SecurityConfig) reconfigureSecurityMechsTestAgent {
			// ReconfigureSecurity is only supported on a DCPAgent in ns_server mode.
			securityConfig.NoTLSSeedNode = true
			agent, err := CreateDcpAgent(&DCPAgentConfig{
				BucketName: "default",
				SeedConfig: SeedConfig{
					HTTPAddrs: []string{"127.0.0.1:1"},
				},
				SecurityConfig: securityConfig,
			}, "test-stream", 0)
			suite.Require().NoError(err)

			return reconfigureSecurityMechsTestAgent{
				reconfigure: agent.ReconfigureSecurity,
				mechs: func() ([]AuthMechanism, []AuthMechanism) {
					agent.connectionSettingsLock.Lock()
					defer agent.connectionSettingsLock.Unlock()
					return agent.authMechanisms, agent.kvMux.getState().authMechanisms
				},
				close: func() { _ = agent.Close() },
			}
		},
	}

	for agentName, createAgent := range agentTypes {
		for _, tc := range testCases {
			suite.Run(agentName+"/"+tc.name, func() {
				auth := tc.createAuth
				if auth == nil {
					auth = PasswordAuthProvider{"username", "password"}
				}

				securityConfig := SecurityConfig{
					UseTLS:         tc.createTLS,
					Auth:           auth,
					AuthMechanisms: tc.createMechs,
				}
				if tc.createTLS {
					securityConfig.TLSRootCAProvider = rootCAProvider
				}

				agent := createAgent(securityConfig)
				defer agent.close()

				agentMechs, kvMuxMechs := agent.mechs()
				suite.Require().Equal(tc.expectedStart, agentMechs)
				suite.Require().Equal(tc.expectedStart, kvMuxMechs)

				for i, s := range tc.steps {
					suite.Require().NoError(agent.reconfigure(s.opts))

					agentMechs, kvMuxMechs := agent.mechs()
					suite.Require().Equal(s.expected, agentMechs, "agent mechanisms after step %d", i)
					suite.Require().Equal(s.expected, kvMuxMechs, "kvMux mechanisms after step %d", i)
				}
			})
		}
	}
}
