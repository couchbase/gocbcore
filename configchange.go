package gocbcore

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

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
