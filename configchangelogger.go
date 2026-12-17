package gocbcore

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
)

// configChangeLogger logs configs on receipt, before they are acted on, with what changed from the latest config
// received for the cluster or bucket.
type configChangeLogger struct {
	lock sync.Mutex
	// last holds the latest config received for the cluster (empty key) and for each bucket.
	last map[string]*cfgBucket
}

// ConfigReceived logs a config that was received, if it is worth logging, and records it as the latest config received
// if it is newer. No lock is held while logging, so that a slow logger does not hold up config handling.
func (l *configChangeLogger) ConfigReceived(cfg *cfgBucket) {
	if level, msg, ok := l.message(cfg); ok {
		logExf(level, 0, "%s", msg)
	}
}

// Reset forgets the configs received, so that the next one for each cluster or bucket is logged as the first. The next
// config may come from a different cluster, with lower revisions.
func (l *configChangeLogger) Reset() {
	l.lock.Lock()
	l.last = nil
	l.lock.Unlock()
}

// message decides how to log a config that was received, and records it as the latest config received if it is newer.
// ok is false if the config should not be logged: when it has the same revision as the latest config received, or is
// newer but has no meaningful change. Those changes are not logged even at DEBUG, as the raw config is already logged
// there when it is received.
func (l *configChangeLogger) message(cfg *cfgBucket) (level LogLevel, msg string, ok bool) {
	l.lock.Lock()
	last := l.last[cfg.Name]
	isNewer := last == nil || revIsNewer(cfg.Rev, cfg.RevEpoch, last.Rev, last.RevEpoch)
	if isNewer {
		if l.last == nil {
			l.last = make(map[string]*cfgBucket)
		}
		l.last[cfg.Name] = cfg
	}
	l.lock.Unlock()

	// A config with the same revision, which every node sends, is not logged.
	if !isNewer && cfg.Rev == last.Rev && cfg.RevEpoch == last.RevEpoch {
		return 0, "", false
	}

	label := "cluster-level config"
	if cfg.Name != "" {
		label = fmt.Sprintf("config for bucket [%s]", maybeRedactMetaData(cfg.Name))
	}
	source := maybeRedactSystemData(cfg.SourceHostname)

	if !isNewer {
		return LogDebug, fmt.Sprintf("Ignored %s from %s: revision %s is older than current %s",
			label, source, cfg.revisionString(), last.revisionString()), true
	}

	var categories configChangeCategories
	if last != nil {
		categories = configChanges(last, cfg)
		if !categories.Meaningful() {
			return 0, "", false
		}
	}

	raw := cfg.raw
	if isLogRedactionLevelFull() {
		raw = redactSystemData(raw)
	}
	if last == nil {
		return LogInfo, fmt.Sprintf("Saw %s for the first time, at revision %s, from %s: %s",
			label, cfg.revisionString(), source, raw), true
	}
	return LogInfo, fmt.Sprintf("Change to %s (revision %s -> %s) [%s] from %s: %s",
		label, last.revisionString(), cfg.revisionString(), categories, source, raw), true
}

type configChangeCategory struct {
	name       string
	meaningful bool
}

var (
	configChangeNodes               = configChangeCategory{"NODES", true}
	configChangeClusterCapabilities = configChangeCategory{"CLUSTER_CAPABILITIES", true}
	configChangeClusterIdentity     = configChangeCategory{"CLUSTER_IDENTITY", true}
	configChangeBucketCapabilities  = configChangeCategory{"BUCKET_CAPABILITIES", true}
	configChangeLocator             = configChangeCategory{"LOCATOR", true}
	configChangeBucketType          = configChangeCategory{"BUCKET_TYPE", true}
	configChangeBucketUUID          = configChangeCategory{"BUCKET_UUID", true}
	configChangeFastForwardMap      = configChangeCategory{"FAST_FORWARD_MAP", true}
	configChangeNumReplicas         = configChangeCategory{"NUM_REPLICAS", true}
	configChangeNumPartitions       = configChangeCategory{"NUM_PARTITIONS", true}

	// The partition map and collections manifest are not meaningful, as they change often.
	configChangePartitionMap        = configChangeCategory{"PARTITION_MAP", false}
	configChangeCollectionsManifest = configChangeCategory{"COLLECTIONS_MANIFEST", false}
)

type configChangeCategories []configChangeCategory

func (c configChangeCategories) Meaningful() bool {
	return slices.ContainsFunc(c, func(category configChangeCategory) bool {
		return category.meaningful
	})
}

func (c configChangeCategories) String() string {
	names := make([]string, len(c))
	for i, category := range c {
		names[i] = category.name
	}
	return strings.Join(names, ", ")
}

func configChanges(oldCfg, newCfg *cfgBucket) configChangeCategories {
	var categories configChangeCategories
	oldMap, newMap := oldCfg.VBucketServerMap, newCfg.VBucketServerMap
	if !slices.EqualFunc(oldCfg.NodesExt, newCfg.NodesExt, sameNodeTopology) {
		categories = append(categories, configChangeNodes)
	}
	if !maps.EqualFunc(oldCfg.ClusterCapabilities, newCfg.ClusterCapabilities, slices.Equal[[]string]) {
		categories = append(categories, configChangeClusterCapabilities)
	}
	if oldCfg.ClusterUUID != newCfg.ClusterUUID || oldCfg.ClusterName != newCfg.ClusterName {
		categories = append(categories, configChangeClusterIdentity)
	}
	if !slices.Equal(oldCfg.Capabilities, newCfg.Capabilities) {
		categories = append(categories, configChangeBucketCapabilities)
	}
	if oldCfg.NodeLocator != newCfg.NodeLocator {
		categories = append(categories, configChangeLocator)
	}
	if oldCfg.BucketType != newCfg.BucketType {
		categories = append(categories, configChangeBucketType)
	}
	if oldCfg.UUID != newCfg.UUID {
		categories = append(categories, configChangeBucketUUID)
	}
	if (len(oldMap.VBucketMapForward) > 0) != (len(newMap.VBucketMapForward) > 0) {
		categories = append(categories, configChangeFastForwardMap)
	}
	if oldMap.NumReplicas != newMap.NumReplicas {
		categories = append(categories, configChangeNumReplicas)
	}
	if len(oldMap.VBucketMap) != len(newMap.VBucketMap) {
		categories = append(categories, configChangeNumPartitions)
	}
	if !slices.EqualFunc(oldMap.VBucketMap, newMap.VBucketMap, slices.Equal[[]int]) {
		categories = append(categories, configChangePartitionMap)
	}
	if oldCfg.CollectionsManifestUID != newCfg.CollectionsManifestUID {
		categories = append(categories, configChangeCollectionsManifest)
	}

	return categories
}

func sameNodeTopology(a, b cfgNodeExt) bool {
	return a.Hostname == b.Hostname &&
		a.Services == b.Services &&
		a.ServerGroup == b.ServerGroup &&
		maps.EqualFunc(a.AltAddresses, b.AltAddresses, sameAltAddress)
}

func sameAltAddress(a, b cfgNodeAltAddress) bool {
	if a.Hostname != b.Hostname || (a.Ports == nil) != (b.Ports == nil) {
		return false
	}
	return a.Ports == nil || *a.Ports == *b.Ports
}

// maxLoggedUnparsableConfigLen limits how much of a config that could not be parsed is logged.
const maxLoggedUnparsableConfigLen = 4096

// unparsableConfigMessage describes a config that could not be parsed.
func unparsableConfigMessage(raw, srcHost string, err error) string {
	if len(raw) > maxLoggedUnparsableConfigLen {
		raw = raw[:maxLoggedUnparsableConfigLen] // We truncate the config to avoid logging too much at WARN.
	}
	errMsg := err.Error()
	if isLogRedactionLevelFull() {
		raw = redactSystemData(raw)
	}
	// The error can quote values from the config.
	return fmt.Sprintf("Ignored config from %s, as it could not be parsed (%s): %s",
		maybeRedactSystemData(srcHost), maybeRedactSystemData(errMsg), raw)
}
