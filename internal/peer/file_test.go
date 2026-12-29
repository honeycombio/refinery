package peer

import (
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFilePeers(t *testing.T) {
	peers := []string{"peer"}

	c := &config.MockConfig{
		PeerManagementType:   "file",
		GetPeersVal:          peers,
		GetPeerListenAddrVal: "10.244.0.114:8081",
	}
	p, err := newPeers(c)
	if err != nil {
		t.Error(err)
	}

	if d, _ := p.GetPeers(); !(len(d) == 2 && d[0] == "peer") {
		t.Error("received", d, "expected", "[peer]")
	}
}

func TestFilePeersReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &config.MockConfig{
			PeerManagementType:   "file",
			GetPeersVal:          []string{"http://peer1:8081"},
			GetPeerListenAddrVal: "0.0.0.0:8081",
		}
		p := &FilePeers{Cfg: c, Logger: &logger.NullLogger{}, Metrics: &metrics.NullMetrics{}}
		require.NoError(t, p.Start())

		var calls atomic.Int64
		p.RegisterUpdatedPeersCallback(func() { calls.Add(1) })
		require.EqualValues(t, 1, calls.Load(), "registering calls the callback once")

		reload := func(peers []string) {
			c.Mux.Lock()
			c.GetPeersVal = peers
			c.Mux.Unlock()
			require.NoError(t, c.Reload())
			synctest.Wait()
		}

		reload([]string{"http://peer1:8081"})
		assert.EqualValues(t, 1, calls.Load(), "a reload with the same peers should not call the callback")

		reload([]string{"http://peer1:8081", "http://peer2:8081"})
		assert.EqualValues(t, 2, calls.Load(), "a reload that adds a peer should call the callback")

		reload(nil)
		assert.EqualValues(t, 3, calls.Load(), "a reload that removes all peers should call the callback")

		// the peer list changes while a new callback is being registered
		var lateCalls atomic.Int64
		p.RegisterUpdatedPeersCallback(func() {
			if lateCalls.Add(1) == 1 {
				reload([]string{"http://peer3:8081"})
			}
		})
		assert.EqualValues(t, 2, lateCalls.Load(), "a reload during registration should call the new callback")
	})
}
