package gocbcore

import (
	"errors"
	"strings"
)

func (suite *UnitTestSuite) TestConfigChanges() {
	load := func() *cfgBucket {
		return suite.loadConfigFromFile("testdata/bucket_config_with_external_addresses.json")
	}

	suite.Run("no changes", func() {
		categories := configChanges(load(), load())
		suite.Assert().Empty(categories)
		suite.Assert().False(categories.Meaningful())
	})

	suite.Run("thisNode is ignored", func() {
		newCfg := load()
		newCfg.NodesExt[0].ThisNode = !newCfg.NodesExt[0].ThisNode
		suite.Assert().Empty(configChanges(load(), newCfg))
	})

	suite.Run("fields outside the categories are ignored", func() {
		newCfg := load()
		newCfg.NodesExt[0].NodeUUID = "replaced"
		newCfg.NodesExt[0].AppTelemetryPath = "/_appTelemetry"
		newCfg.CapabilitiesVersion = "changed"
		suite.Assert().Empty(configChanges(load(), newCfg))
	})

	suite.Run("fast-forward map", func() {
		withForwardMap := func(forwardMap string) *cfgBucket {
			cfg := load()
			if forwardMap != "" {
				cfg.VBucketServerMap.VBucketMapForward = []byte(forwardMap)
			}
			return cfg
		}

		suite.Run("appears", func() {
			categories := configChanges(withForwardMap(""), withForwardMap("[[0]]"))
			suite.Assert().Equal(configChangeCategories{configChangeFastForwardMap}, categories)
			suite.Assert().True(categories.Meaningful())
		})

		suite.Run("disappears", func() {
			categories := configChanges(withForwardMap("[[0]]"), withForwardMap(""))
			suite.Assert().Equal(configChangeCategories{configChangeFastForwardMap}, categories)
			suite.Assert().True(categories.Meaningful())
		})

		suite.Run("content changes", func() {
			suite.Assert().Empty(configChanges(withForwardMap("[[0]]"), withForwardMap("[[1]]")),
				"only the presence of the fast-forward map is compared")
		})
	})

	suite.Run("partition map and manifest are not 'meaningful'", func() {
		newCfg := load()
		newCfg.VBucketServerMap.VBucketMap[0] = []int{2, 1}
		newCfg.CollectionsManifestUID = "5"
		categories := configChanges(load(), newCfg)
		suite.Assert().Equal(configChangeCategories{configChangePartitionMap, configChangeCollectionsManifest}, categories)
		suite.Assert().False(categories.Meaningful())
	})

	suite.Run("alternate address changes", func() {
		changes := map[string]func(node *cfgNodeExt){
			"hostname": func(node *cfgNodeExt) {
				alt := node.AltAddresses["external"]
				alt.Hostname = "renamed"
				node.AltAddresses["external"] = alt
			},
			"port": func(node *cfgNodeExt) {
				node.AltAddresses["external"].Ports.Kv++
			},
			"ports removed": func(node *cfgNodeExt) {
				alt := node.AltAddresses["external"]
				alt.Ports = nil
				node.AltAddresses["external"] = alt
			},
			"network removed": func(node *cfgNodeExt) {
				delete(node.AltAddresses, "external")
			},
		}
		for name, change := range changes {
			suite.Run(name, func() {
				newCfg := load()
				change(&newCfg.NodesExt[0])
				categories := configChanges(load(), newCfg)
				suite.Assert().Equal(configChangeCategories{configChangeNodes}, categories)
				suite.Assert().True(categories.Meaningful())
			})
		}
	})

	suite.Run("meaningful changes", func() {
		newCfg := load()
		newCfg.NodesExt[1].ServerGroup = "group 2"
		newCfg.ClusterCapabilities = map[string][]string{"n1ql": {"enhancedPreparedStatements"}}
		newCfg.ClusterName = "renamed"
		newCfg.Capabilities = append(newCfg.Capabilities, "rangeScan")
		newCfg.NodeLocator = "ketama"
		newCfg.BucketType = "memcached"
		newCfg.UUID = "recreated"
		newCfg.VBucketServerMap.VBucketMapForward = []byte("[[0]]")
		newCfg.VBucketServerMap.NumReplicas++
		newCfg.VBucketServerMap.VBucketMap = newCfg.VBucketServerMap.VBucketMap[:512]
		categories := configChanges(load(), newCfg)
		suite.Assert().Equal(configChangeCategories{configChangeNodes, configChangeClusterCapabilities,
			configChangeClusterIdentity, configChangeBucketCapabilities, configChangeLocator, configChangeBucketType,
			configChangeBucketUUID, configChangeFastForwardMap, configChangeNumReplicas, configChangeNumPartitions,
			configChangePartitionMap}, categories)
		suite.Assert().Equal("NODES, CLUSTER_CAPABILITIES, CLUSTER_IDENTITY, BUCKET_CAPABILITIES, LOCATOR, BUCKET_TYPE, "+
			"BUCKET_UUID, FAST_FORWARD_MAP, NUM_REPLICAS, NUM_PARTITIONS, PARTITION_MAP", categories.String())
		suite.Assert().True(categories.Meaningful())
	})
}

func (suite *UnitTestSuite) TestConfigChangeLogger() {
	cfgWithRev := func(name string, epoch, rev int64) *cfgBucket {
		cfg := suite.loadConfigFromFile("testdata/bucket_config_with_external_addresses.json")
		cfg.Name = name
		cfg.RevEpoch = epoch
		cfg.Rev = rev
		cfg.raw = "{...}"
		return cfg
	}
	var cm configManagementComponent
	// receive passes cfg to the logger, and returns the lines logged while it handled it.
	receive := func(cfg *cfgBucket) *capturedLogs {
		logs := suite.captureLogs()
		cm.logReceivedConfig(cfg)
		return logs
	}

	suite.waitForLogLine(receive(cfgWithRev("travel-sample", 1, 10)), LogInfo,
		"Saw config for bucket [travel-sample] for the first time, at revision 1.10, from localhost: {...}")

	// The same revision is not logged.
	suite.assertNoLogLine(receive(cfgWithRev("travel-sample", 1, 10)), "travel-sample")

	suite.waitForLogLine(receive(cfgWithRev("travel-sample", 1, 9)), LogDebug,
		"Ignored config for bucket [travel-sample] from localhost: revision 1.9 is older than current 1.10")

	// A newer revision with no change is not logged.
	suite.assertNoLogLine(receive(cfgWithRev("travel-sample", 1, 11)), "travel-sample")

	// A newer revision that only changes fields outside the categories is not logged.
	untrackedChanges := cfgWithRev("travel-sample", 1, 12)
	untrackedChanges.NodesExt[0].AppTelemetryPath = "/_appTelemetry"
	untrackedChanges.CapabilitiesVersion = "changed"
	suite.assertNoLogLine(receive(untrackedChanges), "travel-sample")

	// A change that is not meaningful is not logged.
	partitionsMoved := cfgWithRev("travel-sample", 1, 13)
	partitionsMoved.VBucketServerMap.VBucketMap[0] = []int{2, 1}
	suite.assertNoLogLine(receive(partitionsMoved), "travel-sample")

	// The partition map is kept as it was at 1.13, so that only the fast-forward map changes.
	rebalanceStarted := cfgWithRev("travel-sample", 2, 1)
	rebalanceStarted.VBucketServerMap.VBucketMap[0] = []int{2, 1}
	rebalanceStarted.VBucketServerMap.VBucketMapForward = []byte("[[0]]")
	suite.waitForLogLine(receive(rebalanceStarted), LogInfo,
		"Change to config for bucket [travel-sample] (revision 1.13 -> 2.1) [FAST_FORWARD_MAP] from localhost: {...}")

	forwardMapRemoved := cfgWithRev("travel-sample", 2, 2)
	forwardMapRemoved.VBucketServerMap.VBucketMap[0] = []int{2, 1}
	suite.waitForLogLine(receive(forwardMapRemoved), LogInfo,
		"Change to config for bucket [travel-sample] (revision 2.1 -> 2.2) [FAST_FORWARD_MAP] from localhost: {...}")
}

func (suite *UnitTestSuite) TestConfigChangeLoggerClusterLevel() {
	cfg := suite.loadConfigFromFile("testdata/bucket_config_with_external_addresses.json")
	cfg.Name = ""
	cfg.RevEpoch = 1
	cfg.Rev = 5
	cfg.raw = "{...}"
	logs := suite.captureLogs()
	var cm configManagementComponent
	cm.logReceivedConfig(cfg)
	suite.waitForLogLine(logs, LogInfo, "Saw cluster-level config for the first time, at revision 1.5, from localhost: {...}")
}

func (suite *UnitTestSuite) TestConfigChangeLoggerAfterReset() {
	cfgWithRev := func(epoch, rev int64) *cfgBucket {
		cfg := suite.loadConfigFromFile("testdata/bucket_config_with_external_addresses.json")
		cfg.Name = "travel-sample"
		cfg.RevEpoch = epoch
		cfg.Rev = rev
		cfg.raw = "{...}"
		return cfg
	}
	cm := newConfigManager(configManagerProperties{})
	cm.logReceivedConfig(cfgWithRev(1, 10))

	cm.ResetConfig()

	// After a reset, a config with a lower revision is logged as the first rather than ignored as older.
	logs := suite.captureLogs()
	cm.logReceivedConfig(cfgWithRev(1, 5))
	suite.waitForLogLine(logs, LogInfo,
		"Saw config for bucket [travel-sample] for the first time, at revision 1.5, from localhost: {...}")
}

func (suite *UnitTestSuite) TestConfigChangeLoggerRedaction() {
	SetLogRedactionLevel(RedactFull)
	defer SetLogRedactionLevel(RedactNone)

	cfg := suite.loadConfigFromFile("testdata/bucket_config_with_external_addresses.json")
	cfg.Name = "travel-sample"
	cfg.raw = "{...}"
	logs := suite.captureLogs()
	var cm configManagementComponent
	cm.logReceivedConfig(cfg)
	suite.waitForLogLine(logs, LogInfo,
		"Saw config for bucket [<md>travel-sample</md>] for the first time, at revision 0.1073, from <sd>localhost</sd>: <sd>{...}</sd>")
}

func (suite *UnitTestSuite) TestUnparsableConfigMessage() {
	suite.Run("truncated", func() {
		raw := `{"rev":` + strings.Repeat("1", 5000)
		msg := unparsableConfigMessage(raw, "10.0.0.13", errors.New("unexpected end of JSON input"))
		suite.Assert().Equal("Ignored config from 10.0.0.13, as it could not be parsed (unexpected end of JSON input): "+
			raw[:maxLoggedUnparsableConfigLen], msg)
	})

	suite.Run("redacted", func() {
		SetLogRedactionLevel(RedactFull)
		defer SetLogRedactionLevel(RedactNone)

		msg := unparsableConfigMessage(`{"rev":`, "10.0.0.13", errors.New("unexpected end of JSON input"))
		suite.Assert().Equal(`Ignored config from <sd>10.0.0.13</sd>, as it could not be parsed (<sd>unexpected end of JSON input</sd>): <sd>{"rev":</sd>`, msg)
	})
}
