package gocbcore

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/golang/snappy"
	"github.com/stretchr/testify/suite"
)

type DCPTestSuite struct {
	suite.Suite

	*DCPTestConfig
	opAgent  *Agent
	dcpAgent *DCPAgent
	so       *TestStreamObserver
}

func (suite *DCPTestSuite) SupportsFeature(feature TestFeatureCode) bool {
	featureFlagValue := 0
	for _, featureFlag := range suite.FeatureFlags {
		if featureFlag.Feature == feature || featureFlag.Feature == "*" {
			if featureFlag.Enabled {
				featureFlagValue = +1
			} else {
				featureFlagValue = -1
			}
		}
	}
	if featureFlagValue == -1 {
		return false
	} else if featureFlagValue == +1 {
		return true
	}

	switch feature {
	case TestFeatureDCPChangeStreams:
		return !suite.ClusterVersion.Lower(srvVer720)
	case TestFeatureDCPExpiry:
		return !suite.ClusterVersion.Lower(srvVer650)
	case TestFeatureDCPDeleteTimes:
		return !suite.ClusterVersion.Lower(srvVer650)
	case TestFeatureCollections:
		return !suite.ClusterVersion.Lower(srvVer700)
	case TestFeatureDCPSnapshotMarkerV2_2:
		return !suite.ClusterVersion.Lower(srvVer800)
	}

	panic("found unsupported feature code")
}

func (suite *DCPTestSuite) EnsureSupportsFeature(feature TestFeatureCode) {
	if !suite.SupportsFeature(feature) {
		suite.T().Skipf("Skipping test due to disabled feature code: %s", feature)
	}
}

func (suite *DCPTestSuite) SetupSuite() {
	suite.DCPTestConfig = globalDCPTestConfig
	suite.Require().NotEmpty(suite.DCPTestConfig.ConnStr, "Connection string cannot be empty for testing DCP")

	var err error
	suite.opAgent, err = suite.initAgent(suite.makeOpAgentConfig(suite.DCPTestConfig))
	suite.Require().Nil(err)

	flags := memd.DcpOpenFlagProducer

	if suite.SupportsFeature(TestFeatureDCPDeleteTimes) {
		flags |= memd.DcpOpenFlagIncludeDeleteTimes
	}

	suite.dcpAgent, err = suite.initDCPAgent(
		suite.makeDCPAgentConfig(suite.DCPTestConfig, suite.SupportsFeature(TestFeatureDCPExpiry), false),
		"test-stream",
		flags,
	)
	suite.Require().Nil(err, err)

	suite.so = &TestStreamObserver{
		lock:      sync.Mutex{},
		lastSeqno: make(map[uint16]uint64),
		snapshots: make(map[uint16]DcpSnapshotMarker),
		endWg:     sync.WaitGroup{},
	}
}

func (suite *DCPTestSuite) TearDownSuite() {
	if suite.opAgent != nil {
		suite.opAgent.Close()
		suite.opAgent = nil
	}

	if suite.dcpAgent != nil {
		suite.dcpAgent.Close()
		suite.dcpAgent = nil
	}
}

func (suite *DCPTestSuite) makeOpAgentConfig(testConfig *DCPTestConfig) AgentConfig {
	config := AgentConfig{}
	config.FromConnStr(testConfig.ConnStr)

	config.IoConfig.UseMutationTokens = true
	config.IoConfig.UseCollections = true
	config.BucketName = testConfig.BucketName

	config.SecurityConfig.Auth = testConfig.Authenticator

	if config.SecurityConfig.UseTLS {
		if testConfig.CAProvider == nil {
			config.SecurityConfig.TLSRootCAProvider = func() *x509.CertPool {
				return nil
			}
		} else {
			config.SecurityConfig.TLSRootCAProvider = testConfig.CAProvider
		}
	}

	return config
}

func (suite *DCPTestSuite) initAgent(config AgentConfig) (*Agent, error) {
	agent, err := CreateAgent(&config)
	if err != nil {
		return nil, err
	}

	ch := make(chan error)
	_, err = agent.WaitUntilReady(
		time.Now().Add(10*time.Second),
		WaitUntilReadyOptions{},
		func(result *WaitUntilReadyResult, err error) {
			ch <- err
		},
	)
	if err != nil {
		return nil, err
	}

	err = <-ch
	if err != nil {
		return nil, err
	}

	return agent, nil
}

func (suite *DCPTestSuite) makeDCPAgentConfig(testConfig *DCPTestConfig, expiryEnabled bool, changeStreamsEnabled bool) DCPAgentConfig {
	config := DCPAgentConfig{}
	config.FromConnStr(testConfig.ConnStr)

	config.IoConfig.UseCollections = suite.SupportsFeature(TestFeatureCollections)
	config.BucketName = testConfig.BucketName

	if expiryEnabled {
		config.DCPConfig.UseExpiryOpcode = true
	}

	if changeStreamsEnabled {
		config.DCPConfig.UseChangeStreams = true
	}

	config.SecurityConfig.Auth = testConfig.Authenticator

	if config.SecurityConfig.UseTLS {
		if testConfig.CAProvider == nil {
			config.SecurityConfig.TLSRootCAProvider = func() *x509.CertPool {
				return nil
			}
		} else {
			config.SecurityConfig.TLSRootCAProvider = testConfig.CAProvider
		}
	}

	if suite.SupportsFeature(TestFeatureDCPSnapshotMarkerV2_2) {
		config.DCPConfig.MaxSnapshotMarkerVersion = MaxSnapshotMarkerVersionV2_2
	}

	return config
}

func (suite *DCPTestSuite) initDCPAgent(config DCPAgentConfig, streamName string, openFlags memd.DcpOpenFlag) (*DCPAgent, error) {
	agent, err := CreateDcpAgent(&config, streamName, openFlags)
	if err != nil {
		return nil, err
	}

	ch := make(chan error)
	_, err = agent.WaitUntilReady(
		time.Now().Add(10*time.Second),
		WaitUntilReadyOptions{},
		func(result *WaitUntilReadyResult, err error) {
			ch <- err
		},
	)
	if err != nil {
		return nil, err
	}

	err = <-ch
	if err != nil {
		return nil, err
	}

	return agent, nil
}

func TestDCPSuite(t *testing.T) {
	if globalDCPTestConfig == nil {
		t.Skip()
	}
	suite.Run(t, new(DCPTestSuite))
}

func (suite *DCPTestSuite) runMutations(collection, scope string) (map[string]string, []string) {
	expirationsLeft := suite.NumExpirations
	deletionsLeft := int32(suite.NumDeletions)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(suite.NumMutations)

	mutations := make(map[string]string)
	var deletionKeys []string
	lock := new(sync.Mutex)

	for i := 0; i < suite.NumMutations; i++ {
		var expiry uint32
		if expirationsLeft > 0 {
			expiry = 1
			expirationsLeft--
		}

		var doMutation func(ex uint32, id int)
		doMutation = func(ex uint32, id int) {
			var success bool
			defer func() {
				if success {
					wg.Done()
				}
			}()
			ch := make(chan error, 1)
			op, err := suite.opAgent.Set(
				SetOptions{
					Key:            []byte(fmt.Sprintf("key-%d", id)),
					Value:          []byte(fmt.Sprintf("value-%d", id)),
					Expiry:         ex,
					ScopeName:      scope,
					CollectionName: collection,
					Deadline:       time.Now().Add(1000 * time.Millisecond),
				}, func(result *StoreResult, err error) {
					ch <- err
				},
			)
			if err != nil {
				suite.T().Logf("Retrying due to failure sending set: %v", err)
				doMutation(ex, id)
				return
			}

			select {
			case err := <-ch:
				if err != nil {
					suite.T().Logf("Retrying due to failure performing set: %v", err)
					doMutation(ex, id)
					return
				}
			case <-ctx.Done():
				op.Cancel()
				return
			}

			if ex == 0 {
				dLeft := atomic.AddInt32(&deletionsLeft, -1)
				if dLeft >= 0 {
					lock.Lock()
					deletionKeys = append(deletionKeys, fmt.Sprintf("key-%d", id))
					lock.Unlock()
					ch = make(chan error, 1)
					op, err := suite.opAgent.Delete(
						DeleteOptions{
							Key:            []byte(fmt.Sprintf("key-%d", id)),
							CollectionName: collection,
							ScopeName:      scope,
							Deadline:       time.Now().Add(2500 * time.Millisecond),
						}, func(result *DeleteResult, err error) {
							ch <- err
						},
					)
					if err != nil {
						suite.T().Logf("Retrying due to failure sending delete: %v", err)
						doMutation(ex, id)
						return
					}

					select {
					case err := <-ch:
						if err != nil {
							suite.T().Logf("Retrying due to failure performing delete: %v", err)
							doMutation(ex, id)
							return
						}
					case <-ctx.Done():
						op.Cancel()
						return
					}
				} else {
					lock.Lock()
					mutations[fmt.Sprintf("key-%d", id)] = fmt.Sprintf("value-%d", id)
					lock.Unlock()
				}
			}
			success = true
		}

		go doMutation(expiry, i)
	}

	wgCh := make(chan struct{}, 1)
	go func() {
		wg.Wait()
		wgCh <- struct{}{}
	}()

	select {
	case <-ctx.Done():
		suite.T().Fatalf("Failed to perform mutations due to %v", ctx.Err())
	case <-wgCh:
		cancel()
		// Let any expirations do their thing
		time.Sleep(5 * time.Second)
	}

	return mutations, deletionKeys
}

func (suite *DCPTestSuite) getFailoverLogs(nVB int, dcpAgent *DCPAgent) (map[int]FailoverEntry, error) {
	ch := make(chan error)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	failOverEntries := make(map[int]FailoverEntry)

	var openWg sync.WaitGroup
	openWg.Add(nVB)
	lock := sync.Mutex{}

	for i := 0; i < nVB; i++ {
		go func(vbId uint16) {
			op, err := dcpAgent.GetFailoverLog(vbId, func(entries []FailoverEntry, err error) {
				for _, en := range entries {
					lock.Lock()
					failOverEntries[int(vbId)] = en
					lock.Unlock()
				}
				ch <- err
			})

			if err != nil {
				cancel()
				return
			}

			select {
			case err := <-ch:
				if err != nil {
					fmt.Printf("Error received from get failover logs: %v", err)
					cancel()
					return
				}
			case <-ctx.Done():
				op.Cancel()
				return
			}

			openWg.Done()
		}(uint16(i))
	}

	wgCh := make(chan struct{}, 1)
	go func() {
		openWg.Wait()
		wgCh <- struct{}{}
	}()

	select {
	case <-ctx.Done():
		return nil, errors.New("Failed to get failoverlogs")
	case <-wgCh:
		cancel()
	}

	return failOverEntries, nil
}

// Runs a dcp stream on all VBs from the last snapshot to the current seqno
func (suite *DCPTestSuite) runDCPStream(dcpAgent *DCPAgent) int {
	suite.so.newCounter()
	seqnos, err := suite.getCurrentSeqNos(dcpAgent)
	suite.Require().Nil(err, err)

	suite.so.endWg.Add(len(seqnos))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var openWg sync.WaitGroup
	openWg.Add(len(seqnos))

	fo, err := suite.getFailoverLogs(len(seqnos), dcpAgent)
	suite.Require().Nil(err, err)

	// Start streaming from all VBs from the latest snapshot, until the current seqno
	for _, entry := range seqnos {
		go func(en VbSeqNoEntry) {
			ch := make(chan error, 1)
			suite.so.lock.Lock()
			snapshot := suite.so.snapshots[en.VbID]
			suite.so.lock.Unlock()

			op, err := dcpAgent.OpenStream(en.VbID, memd.DcpStreamAddFlagActiveOnly, fo[int(en.VbID)].VbUUID, SeqNo(snapshot.EndSeqNo), en.SeqNo,
				SeqNo(snapshot.StartSeqNo), SeqNo(snapshot.EndSeqNo), suite.so, OpenStreamOptions{}, func(entries []FailoverEntry, err error) {
					ch <- err
				},
			)
			if err != nil {
				cancel()
				return
			}

			select {
			case err := <-ch:
				if err != nil {
					suite.T().Logf("Error received from open stream: %v", err)
					cancel()
					return
				}
			case <-ctx.Done():
				op.Cancel()
				return
			}

			openWg.Done()
		}(entry)
	}

	wgCh := make(chan struct{}, 1)
	go func() {
		openWg.Wait()
		wgCh <- struct{}{}
	}()

	select {
	case <-ctx.Done():
		suite.T().Fatal("Failed to open streams")
	case <-wgCh:
		cancel()
		// Let any expirations do their thing
		time.Sleep(5 * time.Second)
	}

	suite.T().Logf("All streams open, waiting for streams to complete")

	waitCh := make(chan struct{})
	go func() {
		suite.so.endWg.Wait()
		close(waitCh)
	}()

	select {
	case <-time.After(60 * time.Second):
		suite.T().Fatal("Timed out waiting for streams to complete")
	case <-waitCh:
	}

	suite.T().Logf("All streams complete")
	return len(seqnos)
}

func (suite *DCPTestSuite) getCurrentSeqNos(dcpAgent *DCPAgent) ([]VbSeqNoEntry, error) {
	h := makeTestSubHarness(suite.T())

	var seqnos []VbSeqNoEntry
	snapshot, err := dcpAgent.ConfigSnapshot()
	suite.Require().Nil(err, err)

	numNodes, err := snapshot.NumServers()
	suite.Require().Nil(err, err)
	// Get all SeqNos
	for i := 1; i < numNodes+1; i++ {
		h.PushOp(dcpAgent.GetVbucketSeqnos(i, memd.VbucketStateActive, GetVbucketSeqnoOptions{},
			func(entries []VbSeqNoEntry, err error) {
				h.Wrap(func() {
					if err != nil {
						h.Fatalf("GetVbucketSeqnos operation failed: %v", err)
						return
					}

					seqnos = append(seqnos, entries...)
				})
			}))
		h.Wait(0)
	}
	return seqnos, nil
}

func (suite *DCPTestSuite) TestBasic() {
	mutations, deletionKeys := suite.runMutations("", "")

	suite.runDCPStream(suite.dcpAgent)

	// Compaction can run and cause expirations to be hidden from us
	suite.Assert().InDelta(suite.NumMutations, len(suite.so.counter.mutations), float64(suite.NumExpirations))
	suite.Assert().Equal(suite.NumDeletions, len(suite.so.counter.deletions))
	suite.Assert().InDelta(suite.NumExpirations, len(suite.so.counter.expirations), float64(suite.NumExpirations))

	for key, val := range mutations {
		if suite.Assert().Contains(suite.so.counter.mutations, key) {
			suite.Assert().Equal(string(suite.so.counter.mutations[key].Value), val)
		}
	}

	for _, key := range deletionKeys {
		suite.Assert().Contains(suite.so.counter.deletions, key)
	}
}

func (suite *DCPTestSuite) TestScopesBasic() {
	suite.EnsureSupportsFeature(TestFeatureCollections)

	prefix := "dcp_scope_sbasic"
	scopes := suite.makeScopes(suite.NumScopes, prefix, suite.BucketName, suite.opAgent)

	nVB := suite.runDCPStream(suite.dcpAgent)

	pScopes := suite.getPrunedScopeManifests(prefix, scopes)
	suite.Assert().Equal(len(pScopes), len(suite.so.counter.scopes))

	for _, val := range pScopes {
		suite.Assert().Equal(nVB, suite.so.counter.scopes[val.Name])
	}

}

func (suite *DCPTestSuite) TestScopesDrops() {
	suite.EnsureSupportsFeature(TestFeatureCollections)

	// Make scopes
	prefix := "dcp_scope_sdrops"
	scopes := suite.makeScopes(suite.NumScopes, prefix, suite.BucketName, suite.opAgent)

	// Drop all scopes created in this test
	pScopes := suite.getPrunedScopeManifests(prefix, scopes)
	suite.dropScopes(pScopes, suite.BucketName, suite.opAgent)

	nVB := suite.runDCPStream(suite.dcpAgent)

	if !suite.Assert().Equal(suite.NumScopes, len(suite.so.counter.scopesDeleted)) {
		suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
		dumpManifest(suite.opAgent, suite.T())
	}

	for _, val := range pScopes {
		if !suite.Assert().Equal(nVB, suite.so.counter.scopesDeleted[strconv.Itoa(int(val.UID))], fmt.Sprintf("For scope %s", val.Name)) {
			suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
			dumpManifest(suite.opAgent, suite.T())
		}
	}

}

func (suite *DCPTestSuite) TestCollectionsBasic() {
	suite.EnsureSupportsFeature(TestFeatureCollections)

	// Make scopes
	prefix := "dcp_scope_cbasic"
	scopes := suite.makeScopes(suite.NumScopes, prefix, suite.BucketName, suite.opAgent)

	// Make NumCollections per scope
	pScopes := suite.getPrunedScopeManifests(prefix, scopes)
	lastScopeManifest := suite.makeCollections(suite.NumCollections, "dcp_collection_cbasic", pScopes, suite.BucketName, suite.opAgent)
	pScopes = suite.getPrunedScopeManifests(prefix, lastScopeManifest)

	nVB := suite.runDCPStream(suite.dcpAgent)

	if !suite.Assert().Equal(suite.NumScopes, len(suite.so.counter.scopes)) {
		suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopes, suite.so.counter.collections)
		dumpManifest(suite.opAgent, suite.T())
	}
	if !suite.Assert().Equal(suite.NumCollections*suite.NumScopes, len(suite.so.counter.collections)) {
		suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopes, suite.so.counter.collections)
		dumpManifest(suite.opAgent, suite.T())
	}

	for _, val := range pScopes {
		suite.Assert().Equal(nVB, suite.so.counter.scopes[val.Name])
		for _, c := range val.Collections {
			if !suite.Assert().Equal(nVB, suite.so.counter.collections[strconv.Itoa(int(val.UID))+"."+c.Name]) {
				suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopes, suite.so.counter.collections)
				dumpManifest(suite.opAgent, suite.T())
			}
		}
	}
}

func (suite *DCPTestSuite) TestCollectionsScopeDrop() {
	suite.EnsureSupportsFeature(TestFeatureCollections)

	// Make scopes
	prefix := "dcp_scope_csdrop"
	scopes := suite.makeScopes(suite.NumScopes, prefix, suite.BucketName, suite.opAgent)

	// Make NumCollections per scope
	pScopes := suite.getPrunedScopeManifests(prefix, scopes)
	lastScopeManifest := suite.makeCollections(suite.NumCollections, "dcp_collection_csdrop", pScopes, suite.BucketName, suite.opAgent)
	pScopes = suite.getPrunedScopeManifests(prefix, lastScopeManifest)

	// Drop all scopes created in this test, implicitly dropping all the collections
	suite.dropScopes(pScopes, suite.BucketName, suite.opAgent)

	nVB := suite.runDCPStream(suite.dcpAgent)

	if !suite.Assert().Equal(suite.NumScopes, len(suite.so.counter.scopesDeleted)) {
		suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
		dumpManifest(suite.opAgent, suite.T())
	}

	if !suite.Assert().Equal(suite.NumCollections*suite.NumScopes, len(suite.so.counter.collectionsDeleted)) {
		suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
		dumpManifest(suite.opAgent, suite.T())
	}

	for _, s := range pScopes {
		suite.Assert().Equal(nVB, suite.so.counter.scopesDeleted[strconv.Itoa(int(s.UID))], fmt.Sprintf("For scope %s", s.Name))
		for _, c := range s.Collections {
			if !suite.Assert().Equal(nVB, suite.so.counter.collectionsDeleted[strconv.Itoa(int(s.UID))+"."+strconv.Itoa(int(c.UID))]) {
				suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
				dumpManifest(suite.opAgent, suite.T())
			}
		}
	}
}

func (suite *DCPTestSuite) TestCollectionsDrop() {
	suite.EnsureSupportsFeature(TestFeatureCollections)

	// Make scopes
	prefix := "dcp_scope_ccdrop"
	scopes := suite.makeScopes(suite.NumScopes, prefix, suite.BucketName, suite.opAgent)

	// Make NumCollections per scope
	pScopes := suite.getPrunedScopeManifests(prefix, scopes)
	lastScopeManifest := suite.makeCollections(suite.NumCollections, "dcp_collection_ccdrop", pScopes, suite.BucketName, suite.opAgent)
	pScopes = suite.getPrunedScopeManifests(prefix, lastScopeManifest)

	// Drop all collections created in this test
	suite.dropCollections(pScopes, suite.BucketName, suite.opAgent)

	nVB := suite.runDCPStream(suite.dcpAgent)

	if !suite.Assert().Equal(suite.NumScopes, len(suite.so.counter.scopes)) {
		suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
		dumpManifest(suite.opAgent, suite.T())
	}

	if !suite.Assert().Equal(suite.NumCollections*suite.NumScopes, len(suite.so.counter.collectionsDeleted)) {
		suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
		dumpManifest(suite.opAgent, suite.T())
	}

	for _, s := range pScopes {
		suite.Assert().Equal(nVB, suite.so.counter.scopes[s.Name])
		for _, c := range s.Collections {
			if !suite.Assert().Equal(nVB, suite.so.counter.collectionsDeleted[strconv.Itoa(int(s.UID))+"."+strconv.Itoa(int(c.UID))]) {
				suite.T().Logf("Scopes: %+v, Collections: %+v", suite.so.counter.scopesDeleted, suite.so.counter.collectionsDeleted)
				dumpManifest(suite.opAgent, suite.T())
			}
		}
	}
}

func (suite *DCPTestSuite) TestMutationsCollection() {
	suite.EnsureSupportsFeature(TestFeatureCollections)

	// Make scopes
	sPrefix := "dcp_scope_mut"
	cPrefix := "dcp_collection_mut"
	scopes := suite.makeScopes(suite.NumScopes, sPrefix, suite.BucketName, suite.opAgent)

	// Make NumCollections per scope
	pScopes := suite.getPrunedScopeManifests(sPrefix, scopes)
	lastScopeManifest := suite.makeCollections(suite.NumCollections, cPrefix, pScopes, suite.BucketName, suite.opAgent)
	suite.getPrunedScopeManifests(sPrefix, lastScopeManifest)
	time.Sleep(5 * time.Second) // Needed to ensure collection ready before performing mutations.
	mutations, deletionKeys := suite.runMutations(cPrefix+"0", sPrefix+"0")

	suite.runDCPStream(suite.dcpAgent)

	// Compaction can run and cause expirations+deletions to be hidden from us
	suite.Assert().InDelta(suite.NumMutations, len(suite.so.counter.mutations), float64(suite.NumExpirations+suite.NumDeletions))
	suite.Assert().Equal(suite.NumDeletions, len(suite.so.counter.deletions))
	suite.Assert().InDelta(suite.NumExpirations, len(suite.so.counter.expirations), float64(suite.NumExpirations))

	for key, val := range mutations {
		if suite.Assert().Contains(suite.so.counter.mutations, key) {
			suite.Assert().Equal(string(suite.so.counter.mutations[key].Value), val)
		}
	}

	for _, key := range deletionKeys {
		suite.Assert().Contains(suite.so.counter.deletions, key)
	}
}

// Increase historyRetentionSeconds for bucket to ensure preserve change history.
func (suite *DCPTestSuite) TestChangeStreamsAgent() {
	suite.T().Skip("Skipping test by default")

	suite.EnsureSupportsFeature(TestFeatureDCPChangeStreams)

	flags := memd.DcpOpenFlagProducer

	if suite.SupportsFeature(TestFeatureDCPDeleteTimes) {
		flags |= memd.DcpOpenFlagIncludeDeleteTimes
	}

	dcpAgent, err := suite.initDCPAgent(
		suite.makeDCPAgentConfig(suite.DCPTestConfig, suite.SupportsFeature(TestFeatureDCPExpiry), true),
		"test-change-streams",
		flags,
	)
	suite.Require().Nil(err, err)
	defer dcpAgent.Close()

	mutations, deletionKeys := suite.runMutations("", "")

	suite.runDCPStream(dcpAgent)

	// Compaction can run and cause expirations to be hidden from us
	suite.Assert().Equal(suite.NumMutations, len(suite.so.counter.mutations))
	suite.Assert().Equal(suite.NumDeletions, len(suite.so.counter.deletions))
	suite.Assert().InDelta(suite.NumExpirations, len(suite.so.counter.expirations), float64(suite.NumExpirations))

	for key, val := range mutations {
		if suite.Assert().Contains(suite.so.counter.mutations, key) {
			suite.Assert().Equal(string(suite.so.counter.mutations[key].Value), val)
		}
	}

	for _, key := range deletionKeys {
		suite.Assert().Contains(suite.so.counter.deletions, key)
	}
}

func (suite *DCPTestSuite) TestNSAgent() {
	flags := memd.DcpOpenFlagProducer

	if suite.SupportsFeature(TestFeatureDCPDeleteTimes) {
		flags |= memd.DcpOpenFlagIncludeDeleteTimes
	}

	srcCfg := suite.makeDCPAgentConfig(suite.DCPTestConfig, suite.SupportsFeature(TestFeatureDCPExpiry), false)
	if len(srcCfg.SeedConfig.HTTPAddrs) == 0 {
		suite.T().Skip("Skipping test due to no HTTP addresses")
	}
	seedAddr := srcCfg.SeedConfig.HTTPAddrs[0]
	parts := strings.Split(seedAddr, ":")

	if !net.ParseIP(parts[0]).IsLoopback() {
		suite.T().Skip("Skipping test due to not being loopback address")
	}

	if parts[1] != "8091" && parts[1] != "11210" {
		// This should work with non default ports but it makes the test logic too complicated.
		// This implicitly means that if TLS is enabled then this test won't run.
		suite.T().Skip("Skipping test due to non default ports have been supplied")
	}

	connstr := fmt.Sprintf("ns_server://%s", seedAddr)
	config := DCPAgentConfig{
		BucketName: srcCfg.BucketName,
	}
	err := config.FromConnStr(connstr)
	suite.Require().Nil(err, err)

	config.IoConfig = srcCfg.IoConfig
	config.DCPConfig = srcCfg.DCPConfig
	config.SecurityConfig.TLSRootCAProvider = func() *x509.CertPool {
		return nil
	}
	config.SecurityConfig.Auth = srcCfg.SecurityConfig.Auth
	config.SecurityConfig.AuthMechanisms = srcCfg.SecurityConfig.AuthMechanisms

	dcpAgent, err := suite.initDCPAgent(config, "ns-stream", flags)
	suite.Require().Nil(err, err)
	defer dcpAgent.Close()

	mutations, deletionKeys := suite.runMutations("", "")

	suite.runDCPStream(dcpAgent)

	// Compaction can run and cause expirations to be hidden from us
	suite.Assert().InDelta(suite.NumMutations, len(suite.so.counter.mutations), float64(suite.NumExpirations))
	suite.Assert().Equal(suite.NumDeletions, len(suite.so.counter.deletions))
	suite.Assert().InDelta(suite.NumExpirations, len(suite.so.counter.expirations), float64(suite.NumExpirations))

	for key, val := range mutations {
		if suite.Assert().Contains(suite.so.counter.mutations, key) {
			suite.Assert().Equal(string(suite.so.counter.mutations[key].Value), val)
		}
	}

	for _, key := range deletionKeys {
		suite.Assert().Contains(suite.so.counter.deletions, key)
	}
}

func (suite *DCPTestSuite) makeScopes(n int, prefix, bucketName string, agent *Agent) []ManifestScope {
	var scopes []string
	var err error
	var m *Manifest
	for i := 0; i < n; i++ {
		s := prefix + strconv.Itoa(i)
		scopes = append(scopes, s)
		m, err = testCreateScope(s, bucketName, agent)
		suite.Require().Nil(err, err)
	}
	return m.Scopes
}

// Return only the scope manifests with the provided prefix name
func (suite *DCPTestSuite) getPrunedScopeManifests(prefix string, sm []ManifestScope) []ManifestScope {
	var prunedScopes []ManifestScope
	for _, s := range sm {
		match, err := regexp.Match(prefix+"+", []byte(s.Name))
		suite.Require().Nil(err, err)
		if s.Name != "_default" && match {
			prunedScopes = append(prunedScopes, s)
		}
	}
	return prunedScopes
}

func (suite *DCPTestSuite) dropScopes(scopes []ManifestScope, bucketName string, agent *Agent) {
	for _, s := range scopes {
		_, err := testDeleteScope(s.Name, bucketName, agent, true)
		suite.Require().Nil(err, err)
	}
}

func (suite *DCPTestSuite) dropCollections(scopes []ManifestScope, bucketName string, agent *Agent) {
	for _, s := range scopes {
		for _, c := range s.Collections {
			_, err := testDeleteCollection(c.Name, s.Name, bucketName, agent, true)
			suite.Require().Nil(err, err)
		}
	}
}

func (suite *DCPTestSuite) makeCollections(n int, prefix string, scopes []ManifestScope, bucketName string, agent *Agent) []ManifestScope {
	var m *Manifest
	var err error
	for _, s := range scopes {
		for i := 0; i < n; i++ {
			c := prefix + strconv.Itoa(i)
			m, err = testCreateCollection(c, s.Name, bucketName, agent)
			suite.Require().Nil(err, err)
		}
	}

	return m.Scopes
}

func newKvMuxWithErrInjection(kvMux *kvMux, failureCount int, code memd.CmdCode, errToInject error) *kvMuxWithErrInjection {
	return &kvMuxWithErrInjection{
		kvMux:        kvMux,
		failureCount: failureCount,
		code:         code,
		errToInject:  errToInject,
		retryCounts:  make(map[string]int),
	}
}

type kvMuxWithErrInjection struct {
	failureCount int          // How many temporary failures will be injected for each request
	code         memd.CmdCode // The command code for which to inject the temporary failures
	errToInject  error        // The error to inject

	retryCounts      map[string]int
	retryCountsMutex sync.Mutex

	*kvMux
}

func (mux *kvMuxWithErrInjection) DispatchDirect(req *memdQRequest) (PendingOp, error) {
	if req.Command != mux.code {
		return mux.kvMux.DispatchDirect(req)
	}

	mux.retryCountsMutex.Lock()
	if _, exists := mux.retryCounts[req.Identifier()]; exists {
		mux.retryCounts[req.Identifier()]++
	} else {
		mux.retryCounts[req.Identifier()] = 1
	}

	if count, _ := mux.retryCounts[req.Identifier()]; count > mux.failureCount {
		// Exceeded specified number of retries
		mux.retryCountsMutex.Unlock()
		return mux.kvMux.DispatchDirect(req)
	}
	mux.retryCountsMutex.Unlock()

	fmt.Printf("!!! Injecting error %s\n", mux.errToInject)

	shortCircuit, routeErr := mux.handleOpRoutingResp(nil, req, mux.errToInject)
	if shortCircuit {
		return req, nil
	}

	return nil, routeErr
}

func (suite *DCPTestSuite) runOpenStreamRetryTest(retryLimit int, strategy RetryStrategy, errorToInject, expectedError error) {
	flags := memd.DcpOpenFlagProducer

	if suite.SupportsFeature(TestFeatureDCPDeleteTimes) {
		flags |= memd.DcpOpenFlagIncludeDeleteTimes
	}

	dcpAgent, err := suite.initDCPAgent(
		suite.makeDCPAgentConfig(suite.DCPTestConfig, suite.SupportsFeature(TestFeatureDCPExpiry), false),
		"retry-test",
		flags,
	)
	suite.Require().NoError(err)
	defer dcpAgent.Close()

	dcpAgent.dcp.dispatcher = newKvMuxWithErrInjection(dcpAgent.dcp.dispatcher.(*kvMux), retryLimit, memd.CmdDcpStreamReq, errorToInject)

	suite.so.newCounter()
	entries, err := suite.getCurrentSeqNos(dcpAgent)
	suite.Require().NoError(err)

	entry := entries[0]

	fo, err := suite.getFailoverLogs(len(entries), dcpAgent)
	suite.Require().Nil(err, err)

	ch := make(chan error, 1)
	suite.so.lock.Lock()
	snapshot := suite.so.snapshots[entry.VbID]
	suite.so.lock.Unlock()

	opts := OpenStreamOptions{
		RetryStrategy: strategy,
	}

	suite.so.endWg.Add(1)

	_, err = dcpAgent.OpenStream(entry.VbID, memd.DcpStreamAddFlagActiveOnly, fo[int(entry.VbID)].VbUUID, SeqNo(snapshot.EndSeqNo), entry.SeqNo,
		SeqNo(snapshot.StartSeqNo), SeqNo(snapshot.EndSeqNo), suite.so, opts, func(entries []FailoverEntry, err error) {
			ch <- err
		},
	)
	if expectedError == nil {
		suite.Require().NoError(err)
	} else if errors.Is(err, expectedError) {
		suite.so.endWg.Done()
		return
	}

	err = <-ch
	if expectedError == nil {
		suite.Require().NoError(err)
	} else if errors.Is(err, expectedError) {
		suite.so.endWg.Done()
		return
	}

	suite.T().Logf("Stream open, waiting for stream to complete")

	waitCh := make(chan struct{})
	go func() {
		suite.so.endWg.Wait()
		close(waitCh)
	}()

	select {
	case <-time.After(60 * time.Second):
		suite.T().Fatal("Timed out waiting for stream to complete")
	case <-waitCh:
	}

	suite.T().Logf("All streams complete")
}

func (suite *DCPTestSuite) TestOpenStreamRetry() {
	suite.Run("Default retry strategy", func() {
		suite.runOpenStreamRetryTest(3, nil, ErrMemdTmpFail, ErrTemporaryFailure)
	})

	suite.Run("Best effort retry strategy", func() {
		suite.runOpenStreamRetryTest(3, NewBestEffortRetryStrategy(nil), ErrMemdTmpFail, nil)
	})

	suite.Run("Best effort retry strategy timeout", func() {
		suite.runOpenStreamRetryTest(1000, NewBestEffortRetryStrategy(nil), ErrMemdTmpFail, ErrUnambiguousTimeout)
	})

	suite.Run("Fast fail retry strategy", func() {
		suite.runOpenStreamRetryTest(3, newFailFastRetryStrategy(), ErrMemdTmpFail, ErrTemporaryFailure)
	})

	suite.Run("Best effort retry strategy non-retriable error", func() {
		suite.runOpenStreamRetryTest(3, NewBestEffortRetryStrategy(nil), ErrMemdDCPStreamIDInvalid, ErrDCPStreamIDInvalid)
	})
}

func (suite *DCPTestSuite) createTestBucket(name string) {
	data := url.Values{}
	data.Set("name", name)
	data.Set("ramQuota", "100")
	data.Set("bucketType", "couchbase")
	data.Set("compressionMode", "active")
	data.Set("flushEnabled", "1")

	ch := make(chan error, 1)
	_, err := suite.opAgent.DoHTTPRequest(&HTTPRequest{
		Service:  MgmtService,
		Path:     "/pools/default/buckets",
		Method:   "POST",
		Body:     []byte(data.Encode()),
		Headers:  map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
		Deadline: time.Now().Add(10 * time.Second),
	}, func(res *HTTPResponse, err error) {
		if err != nil {
			ch <- err
			return
		}
		if res.Body != nil {
			res.Body.Close()
		}
		if res.StatusCode != 202 {
			ch <- fmt.Errorf("unexpected status code creating bucket: %d", res.StatusCode)
			return
		}
		ch <- nil
	})
	suite.Require().NoError(err)
	suite.Require().NoError(<-ch)
}

func (suite *DCPTestSuite) deleteTestBucket(name string) {
	ch := make(chan error, 1)
	_, err := suite.opAgent.DoHTTPRequest(&HTTPRequest{
		Service:  MgmtService,
		Path:     fmt.Sprintf("/pools/default/buckets/%s", name),
		Method:   "DELETE",
		Headers:  make(map[string]string),
		Deadline: time.Now().Add(10 * time.Second),
	}, func(res *HTTPResponse, err error) {
		if err != nil {
			ch <- err
			return
		}
		if res.Body != nil {
			res.Body.Close()
		}
		ch <- nil
	})
	if err != nil {
		suite.T().Logf("Failed to send delete bucket request: %v", err)
		return
	}
	if err := <-ch; err != nil {
		suite.T().Logf("Failed to delete bucket: %v", err)
	}
}

// TestNoValueCompressedDCP verifies that DCP mutations are not silently dropped
// when the DcpOpenFlagNoValue flag is used and the server sets the compressed
// datatype flag on a document with an omitted body. This reproduces a production
// issue where resolveRequest failed to decompress the empty value and dropped the event.
func (suite *DCPTestSuite) TestNoValueCompressedDCP() {
	bucketName := "dcp_novalue_compress"

	suite.createTestBucket(bucketName)
	defer suite.deleteTestBucket(bucketName)

	opCfg := suite.makeOpAgentConfig(suite.DCPTestConfig)
	opCfg.BucketName = bucketName
	opCfg.CompressionConfig.Enabled = true

	// We're connecting to a bucket that probably isn't ready yet so we're probably going to end up logging some
	// warning when connections fail to be established.
	globalTestLogger.SuppressWarnings(true)
	opAgent, err := CreateAgent(&opCfg)
	suite.Require().NoError(err)

	ch := make(chan error)
	_, err = opAgent.WaitUntilReady(
		time.Now().Add(10*time.Second),
		WaitUntilReadyOptions{
			RetryStrategy: NewBestEffortRetryStrategy(nil),
		},
		func(result *WaitUntilReadyResult, err error) {
			ch <- err
		},
	)
	suite.Require().NoError(err)

	err = <-ch
	suite.Require().NoError(err)
	defer opAgent.Close()
	globalTestLogger.SuppressWarnings(false)

	// Store JSON documents pre-compressed with snappy. By sending the data with the
	// compressed datatype flag already set, we guarantee the server stores the document
	// as compressed regardless of whether the memdClient negotiated snappy.
	numDocs := 10
	docKeys := make([]string, numDocs)
	rawValue := []byte(`{"field":"` + strings.Repeat("x", 200) + `","another":"` + strings.Repeat("y", 200) + `"}`)
	compressedValue := snappy.Encode(nil, rawValue)

	for i := 0; i < numDocs; i++ {
		docKeys[i] = fmt.Sprintf("compressed-novalue-test-%d", i)
		setCh := make(chan error, 1)
		_, err = opAgent.Set(SetOptions{
			Key:           []byte(docKeys[i]),
			Value:         compressedValue,
			Datatype:      uint8(memd.DatatypeFlagJSON) | uint8(memd.DatatypeFlagCompressed),
			Deadline:      time.Now().Add(10 * time.Second),
			RetryStrategy: NewBestEffortRetryStrategy(nil),
		}, func(result *StoreResult, err error) {
			setCh <- err
		})
		suite.Require().NoError(err)
		suite.Require().NoError(<-setCh)
	}

	// Create a DCP agent with NoValue + IncludeXattrs flags. When both are set and a
	// document has no xattrs, the server omits the body but preserves the underlying
	// datatype (including the compressed flag), producing the empty-value-with-compressed-
	// datatype scenario that triggers the bug.
	dcpCfg := suite.makeDCPAgentConfig(suite.DCPTestConfig, false, false)
	dcpCfg.BucketName = bucketName
	flags := memd.DcpOpenFlagProducer | memd.DcpOpenFlagNoValueWithUnderlyingDatatype | memd.DcpOpenFlagIncludeXattrs
	dcpAgent, err := suite.initDCPAgent(dcpCfg, "novalue-compress-test", flags)
	suite.Require().NoError(err)
	defer dcpAgent.Close()

	// Set up a fresh stream observer.
	so := &TestStreamObserver{
		lock:      sync.Mutex{},
		lastSeqno: make(map[uint16]uint64),
		snapshots: make(map[uint16]DcpSnapshotMarker),
		endWg:     sync.WaitGroup{},
	}
	so.newCounter()

	seqnos, err := suite.getCurrentSeqNos(dcpAgent)
	suite.Require().NoError(err)

	so.endWg.Add(len(seqnos))

	fo, err := suite.getFailoverLogs(len(seqnos), dcpAgent)
	suite.Require().NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var openWg sync.WaitGroup
	openWg.Add(len(seqnos))

	for _, entry := range seqnos {
		go func(en VbSeqNoEntry) {
			ch := make(chan error, 1)
			op, err := dcpAgent.OpenStream(en.VbID, memd.DcpStreamAddFlagActiveOnly, fo[int(en.VbID)].VbUUID, 0, en.SeqNo,
				0, 0, so, OpenStreamOptions{}, func(entries []FailoverEntry, err error) {
					ch <- err
				},
			)
			if err != nil {
				cancel()
				return
			}

			select {
			case err := <-ch:
				if err != nil {
					suite.T().Logf("Error received from open stream: %v", err)
					cancel()
					return
				}
			case <-ctx.Done():
				op.Cancel()
				return
			}

			openWg.Done()
		}(entry)
	}

	wgCh := make(chan struct{}, 1)
	go func() {
		openWg.Wait()
		wgCh <- struct{}{}
	}()

	select {
	case <-ctx.Done():
		suite.T().Fatal("Failed to open streams")
	case <-wgCh:
	}

	suite.T().Logf("All streams open, waiting for streams to complete")

	waitCh := make(chan struct{})
	go func() {
		so.endWg.Wait()
		close(waitCh)
	}()

	select {
	case <-time.After(60 * time.Second):
		suite.T().Fatal("Timed out waiting for streams to complete")
	case <-waitCh:
	}

	// The key assertion: every mutation must have been received, not silently dropped
	// due to a snappy decompression failure on the empty value.
	for _, key := range docKeys {
		suite.Require().Contains(so.counter.mutations, key,
			"DCP mutation for %s was dropped - likely due to snappy decompression failure on empty value with compressed datatype flag", key)

		mutation := so.counter.mutations[key]
		suite.Assert().Empty(mutation.Value, "expected empty value with DcpOpenFlagNoValue for key %s", key)
	}
}
