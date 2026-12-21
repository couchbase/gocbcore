package gocbcore

import (
	"sync/atomic"
	"time"

	"github.com/couchbase/gocbcore/v10/memd"
)

// writeRecordingMemdConn is a blockingMemdConn that hands each written packet to the test.
type writeRecordingMemdConn struct {
	*blockingMemdConn
	written chan *memd.Packet
}

func (c *writeRecordingMemdConn) WritePacket(pkt *memd.Packet) error {
	c.written <- pkt
	return nil
}

func (suite *UnitTestSuite) TestMemdPipelineClientSkipsRequestCancelledBeforeWrite() {
	conn := &writeRecordingMemdConn{
		blockingMemdConn: newBlockingMemdConn(),
		written:          make(chan *memd.Packet, 2),
	}
	client := newTestMemdClient(true)
	client.conn = conn
	client.run()

	pipeline := &memdPipeline{address: "127.0.0.1:11210", queue: newMemdOpQueue()}
	pipecli := newMemdPipelineClient(pipeline, &newMemdPipelineClientOptions{})

	noopCallback := func(*memdQResponse, *memdQRequest, error) {}

	// Marking a queued request as completed gives the same state as a timeout that fires after the I/O loop has taken
	// the request from the queue but before it has written it.
	cancelledReq := &memdQRequest{
		Packet: memd.Packet{
			Magic:   memd.CmdMagicReq,
			Command: memd.CmdGet,
		},
		Callback: noopCallback,
	}
	suite.Require().NoError(pipeline.queue.Push(cancelledReq, 0))
	atomic.StoreUint32(&cancelledReq.isCompleted, 1) // This 'cancels' the request

	nextReq := &memdQRequest{
		Packet: memd.Packet{
			Magic:   memd.CmdMagicReq,
			Command: memd.CmdSet,
		},
		Callback: noopCallback,
	}
	suite.Require().NoError(pipeline.queue.Push(nextReq, 0))

	ioLoopDone := make(chan struct{})
	go func() {
		pipecli.ioLoop(client)
		close(ioLoopDone)
	}()

	select {
	case pkt := <-conn.written:
		suite.Assert().Equal(memd.CmdSet, pkt.Command, "the cancelled request was written")
	case <-time.After(5 * time.Second):
		suite.FailNow("the request after the cancelled one was not written")
	}

	select {
	case <-client.CloseNotify():
		suite.Fail("the connection was closed")
	default:
	}

	suite.Require().NoError(client.Close())
	select {
	case <-ioLoopDone:
	case <-time.After(5 * time.Second):
		suite.Fail("the I/O loop did not stop after the connection closed")
	}
}
