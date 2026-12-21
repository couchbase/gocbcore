package gocbcore

import (
	"bytes"
	"fmt"
)

type routeEndpoints struct {
	SSLEndpoints    []routeEndpoint
	NonSSLEndpoints []routeEndpoint
}

type routeEndpoint struct {
	Address     string
	IsSeedNode  bool
	ServerGroup string

	// NodeUUID is a unique identifier for the node that is given by ns-server.
	NodeUUID string

	// CanonicalAddress is the address for the node as given in cfgBucket.NodesExt[<index>].Hostname.
	// This is not affected by whether alternate addresses are used. Only used as an attribute for app telemetry metrics.
	CanonicalAddress string
}

type routeConfig struct {
	revID              int64
	revEpoch           int64
	uuid               string
	name               string
	bktType            bucketType
	kvServerList       routeEndpoints
	capiEpList         routeEndpoints
	mgmtEpList         routeEndpoints
	n1qlEpList         routeEndpoints
	ftsEpList          routeEndpoints
	cbasEpList         routeEndpoints
	eventingEpList     routeEndpoints
	gsiEpList          routeEndpoints
	backupEpList       routeEndpoints
	appTelemetryEpList routeEndpoints
	vbMap              *vbucketMap
	ketamaMap          *ketamaContinuum

	clusterCapabilitiesVer []int
	clusterCapabilities    map[string][]string

	bucketCapabilities    []string
	bucketCapabilitiesVer string

	clusterUUID string
	clusterName string

	prod string

	// collectionsManifestUID is nil when the config does not contain a collections manifest uid.
	collectionsManifestUID *uint64
}

func (config *routeConfig) DebugString() string {
	var buffer bytes.Buffer

	buffer.WriteString(fmt.Sprintf("Revision ID: %d\n", config.revID))       //nolint:staticcheck // QF1012
	buffer.WriteString(fmt.Sprintf("Revision Epoch: %d\n", config.revEpoch)) //nolint:staticcheck // QF1012

	if config.name != "" {
		fmt.Fprintf(&buffer, "Bucket: %s\n", config.name)
	}

	addEps := func(title string, eps routeEndpoints) {
		fmt.Fprintf(&buffer, "%s Eps:\n", title)
		fmt.Fprintln(&buffer, "  TLS:")
		for _, ep := range eps.SSLEndpoints {
			fmt.Fprintf(&buffer, "  - %s seed: %t\n", ep.Address, ep.IsSeedNode)
		}
		fmt.Fprintln(&buffer, "  Non-TLS:")
		for _, ep := range eps.NonSSLEndpoints {
			fmt.Fprintf(&buffer, "  - %s seed: %t\n", ep.Address, ep.IsSeedNode)
		}
	}
	addEps("Capi", config.capiEpList)
	addEps("Mgmt", config.mgmtEpList)
	addEps("N1ql", config.n1qlEpList)
	addEps("FTS", config.ftsEpList)
	addEps("CBAS", config.cbasEpList)
	addEps("Eventing", config.eventingEpList)
	addEps("GSI", config.gsiEpList)
	addEps("Backup", config.backupEpList)

	if config.vbMap != nil {
		fmt.Fprintln(&buffer, "VBMap:")
		fmt.Fprintf(&buffer, "%+v\n", config.vbMap)
	} else {
		fmt.Fprintln(&buffer, "VBMap: not-used")
	}

	if config.ketamaMap != nil {
		fmt.Fprintln(&buffer, "KetamaMap:")
		fmt.Fprintf(&buffer, "%+v\n", config.ketamaMap)
	} else {
		fmt.Fprintln(&buffer, "KetamaMap: not-used")
	}

	if config.collectionsManifestUID != nil {
		fmt.Fprintf(&buffer, "Collections Manifest UID: %x\n", *config.collectionsManifestUID)
	}

	if config.prod != "" {
		fmt.Fprintln(&buffer, "Prod:")
		fmt.Fprintln(&buffer, config.prod)
	}

	return buffer.String()
}

// revisionString formats the config's revision as epoch.rev.
func (config *routeConfig) revisionString() string {
	return fmt.Sprintf("%d.%d", config.revEpoch, config.revID)
}

func (config *routeConfig) IsValid() bool {
	if (len(config.kvServerList.SSLEndpoints) == 0 || len(config.mgmtEpList.SSLEndpoints) == 0) &&
		(len(config.kvServerList.NonSSLEndpoints) == 0 || len(config.mgmtEpList.NonSSLEndpoints) == 0) {
		return false
	}
	switch config.bktType {
	case bktTypeCouchbase:
		return config.vbMap != nil && config.vbMap.IsValid()
	case bktTypeMemcached:
		return config.ketamaMap != nil && config.ketamaMap.IsValid()
	case bktTypeNone:
		return true
	default:
		return false
	}
}

func (config *routeConfig) IsGCCCPConfig() bool {
	return config.bktType == bktTypeNone
}

func (config *routeConfig) ContainsClusterCapability(version int, category, capability string) bool {
	caps := config.clusterCapabilities
	capsVer := config.clusterCapabilitiesVer
	if len(capsVer) == 0 || caps == nil {
		return false
	}

	if capsVer[0] == version {
		for cat, catCapabilities := range caps {
			switch cat {
			case category:
				for _, capa := range catCapabilities {
					switch capa {
					case capability:
						return true
					}
				}
			}
		}
	}

	return false
}

func (config *routeConfig) ContainsBucketCapability(needleCap string) bool {
	for _, capa := range config.bucketCapabilities {
		if capa == needleCap {
			return true
		}
	}
	return false
}

func (config *routeConfig) IsNewerThan(oldCfg *routeConfig) bool {
	if config.revEpoch == oldCfg.revEpoch && config.revID == 0 {
		logDebugf("Unversioned configuration data, switching.")
		return true
	}

	if revIsNewer(config.revID, config.revEpoch, oldCfg.revID, oldCfg.revEpoch) {
		return true
	}

	if config.revID == oldCfg.revID && config.revEpoch == oldCfg.revEpoch {
		logDebugf("Ignoring configuration with identical revision number - %d.%d", config.revEpoch, config.revID)
	} else {
		logDebugf("Ignoring new configuration as it has an older revision. Old: %d.%d, new: %d.%d",
			oldCfg.revEpoch, oldCfg.revID, config.revEpoch, config.revID)
	}
	return false
}
