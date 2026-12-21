package gocbcore

import (
	"time"
)

func (suite *UnitTestSuite) TestKvMux_HasBucketCapabilityStatusNoState() {
	// No mux state, shouldn't actually happen in practise.
	mux := kvMux{}

	suite.Assert().True(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnknown))
	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusSupported))
	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnsupported))
	suite.Assert().True(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnknown))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusSupported))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnsupported))
}

func (suite *UnitTestSuite) TestKvMux_HasBucketCapabilityStatusBlankState() {
	cfg := &routeConfig{
		revID: -1,
	}
	// Mux state as if we haven't received a config yet.
	muxState := newKVMuxState(cfg, nil, nil, nil, nil, "", nil, nil)

	mux := kvMux{}
	mux.updateState(nil, muxState)

	suite.Assert().True(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnknown))
	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusSupported))
	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnsupported))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnknown))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusSupported))
	suite.Assert().True(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnsupported))
}

func (suite *UnitTestSuite) TestKvMux_HasBucketCapabilityStatusUnsupported() {
	// Mux state as if we have received a config yet.
	muxState := &kvMuxState{
		routeCfg: routeConfig{
			revID: 1,
		},
		bucketCapabilities: map[BucketCapability]CapabilityStatus{
			BucketCapabilityReplaceBodyWithXattr: CapabilityStatusUnsupported,
		},
	}

	mux := kvMux{}
	mux.updateState(nil, muxState)

	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnknown))
	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusSupported))
	suite.Assert().True(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnsupported))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnknown))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusSupported))
	suite.Assert().True(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnsupported))
}

func (suite *UnitTestSuite) TestKvMux_HasBucketCapabilityStatusSupported() {
	// Mux state as if we have received a config yet.
	muxState := &kvMuxState{
		routeCfg: routeConfig{
			revID: 1,
		},
		bucketCapabilities: map[BucketCapability]CapabilityStatus{
			BucketCapabilityReplaceBodyWithXattr: CapabilityStatusSupported,
		},
	}

	mux := kvMux{}
	mux.updateState(nil, muxState)

	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnknown))
	suite.Assert().True(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusSupported))
	suite.Assert().False(mux.HasBucketCapabilityStatus(BucketCapabilityReplaceBodyWithXattr, CapabilityStatusUnsupported))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnknown))
	suite.Assert().False(mux.HasBucketCapabilityStatus(9999, CapabilityStatusSupported))
	suite.Assert().True(mux.HasBucketCapabilityStatus(9999, CapabilityStatusUnsupported))
}

func (suite *UnitTestSuite) TestKvMux_GetByConnIDNilClient() {
	target := &memdClient{connID: "target"}
	muxState := &kvMuxState{
		pipelines: []*memdPipeline{
			{
				clients: []*memdPipelineClient{
					{client: nil},
					{client: &memdClient{connID: "other"}},
				},
			},
			{
				clients: []*memdPipelineClient{
					{client: nil},
					{client: target},
				},
			},
		},
	}

	mux := kvMux{}
	mux.updateState(nil, muxState)

	cli, err := mux.GetByConnID("target")
	suite.Require().NoError(err)
	suite.Assert().Same(target, cli)

	cli, err = mux.GetByConnID("missing")
	suite.Assert().ErrorIs(err, errConnectionIDInvalid)
	suite.Assert().Nil(cli)
}

type kvMuxBlockResult struct {
	state *kvMuxState
	err   error
}

func newKVMuxForConfigTest() *kvMux {
	cfgMgr := newConfigManager(configManagerProperties{})
	initialState := newKVMuxState(&routeConfig{revID: -1}, nil, nil, nil, nil, "", nil, newDeadPipeline(1))
	return newKVMux(kvMuxProps{QueueSize: 1}, cfgMgr, nil, nil, nil, initialState, nil)
}

func (suite *UnitTestSuite) blockUntilFirstConfig(mux *kvMux, deadline time.Time) <-chan kvMuxBlockResult {
	resCh := make(chan kvMuxBlockResult, 1)
	_, err := mux.BlockUntilFirstConfig(deadline, "test", func(state *kvMuxState, err error) {
		resCh <- kvMuxBlockResult{state: state, err: err}
	})
	suite.Require().NoError(err)

	return resCh
}

// An SRV refresh that finds only unknown addresses applies a placeholder config with revID -1 after a real config.
// Callers must wait for the next real config, and applying it must not panic.
func (suite *UnitTestSuite) TestKvMux_BlockUntilFirstConfigWaitsAfterSRVRefreshPlaceholder() {
	mux := newKVMuxForConfigTest()

	resCh := suite.blockUntilFirstConfig(mux, time.Now().Add(time.Second))
	mux.OnNewRouteConfig(&routeConfig{revID: 1})

	res := <-resCh
	suite.Require().NoError(res.err)
	suite.Assert().Equal(int64(1), res.state.RevID())

	// The placeholder config that attemptSRVRefresh builds.
	mux.OnNewRouteConfig(&routeConfig{revID: -1})

	resCh = suite.blockUntilFirstConfig(mux, time.Now().Add(time.Second))
	select {
	case res := <-resCh:
		suite.T().Fatalf("BlockUntilFirstConfig returned before a real config, err: %v", res.err)
	case <-time.After(50 * time.Millisecond):
	}

	mux.OnNewRouteConfig(&routeConfig{revID: 2})

	res = <-resCh
	suite.Require().NoError(res.err)
	suite.Assert().Equal(int64(2), res.state.RevID())
}

// Consecutive placeholder configs must keep callers waiting on the same channel until a real config arrives.
func (suite *UnitTestSuite) TestKvMux_BlockUntilFirstConfigWaitsAcrossPlaceholders() {
	mux := newKVMuxForConfigTest()

	resCh := suite.blockUntilFirstConfig(mux, time.Now().Add(time.Second))
	mux.OnNewRouteConfig(&routeConfig{revID: -1})
	mux.OnNewRouteConfig(&routeConfig{revID: -1})

	select {
	case res := <-resCh:
		suite.T().Fatalf("BlockUntilFirstConfig returned before a real config, err: %v", res.err)
	case <-time.After(50 * time.Millisecond):
	}

	mux.OnNewRouteConfig(&routeConfig{revID: 3})

	res := <-resCh
	suite.Require().NoError(res.err)
	suite.Assert().Equal(int64(3), res.state.RevID())
}

// A caller waiting after a placeholder config times out at its deadline if no real config arrives.
func (suite *UnitTestSuite) TestKvMux_BlockUntilFirstConfigTimesOutAfterPlaceholder() {
	mux := newKVMuxForConfigTest()
	mux.OnNewRouteConfig(&routeConfig{revID: 1})
	mux.OnNewRouteConfig(&routeConfig{revID: -1})

	resCh := suite.blockUntilFirstConfig(mux, time.Now().Add(50*time.Millisecond))

	select {
	case res := <-resCh:
		suite.Assert().ErrorIs(res.err, ErrTimeout)
		suite.Assert().Nil(res.state)
	case <-time.After(time.Second):
		suite.T().Fatal("BlockUntilFirstConfig did not time out")
	}
}
