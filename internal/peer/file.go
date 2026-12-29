package peer

import (
	"slices"
	"sync"

	"github.com/honeycombio/refinery/config"
	"github.com/honeycombio/refinery/logger"
	"github.com/honeycombio/refinery/metrics"
)

var _ Peers = (*FilePeers)(nil)

type FilePeers struct {
	Cfg     config.Config   `inject:""`
	Logger  logger.Logger   `inject:""`
	Metrics metrics.Metrics `inject:"metrics"`
	Done    chan struct{}

	publicAddr string

	// mut guards hash and callbacks: config reloads run concurrently with callback registration.
	mut       sync.Mutex
	hash      uint64
	callbacks []func()
}

// GetPeers returns the list of peers, including the host itself.
func (p *FilePeers) GetPeers() ([]string, error) {
	addr, err := publicAddr(p.Logger, p.Cfg)
	if err != nil {
		return nil, err
	}
	peers := p.Cfg.GetPeers()
	peers = append(peers, addr)
	p.Metrics.Gauge("num_file_peers", float64(len(peers)))
	return peers, nil
}

func (p *FilePeers) GetInstanceID() (string, error) {
	return p.publicAddr, nil
}

func (p *FilePeers) RegisterUpdatedPeersCallback(callback func()) {
	// add the callback to the list first, so that a reload during the call below is not missed
	p.mut.Lock()
	p.callbacks = append(p.callbacks, callback)
	p.mut.Unlock()
	// whenever registered, call the callback immediately
	callback()
}

var filePeersMetrics = []metrics.Metadata{
	{Name: "num_file_peers", Type: metrics.Gauge, Unit: metrics.Dimensionless, Description: "Number of peers in the file peer list"},
}

func (p *FilePeers) Start() (err error) {
	for _, metric := range filePeersMetrics {
		p.Metrics.Register(metric)
	}

	p.publicAddr, err = publicAddr(p.Logger, p.Cfg)
	if err != nil {
		return err
	}

	p.hash = hashList(p.Cfg.GetPeers())
	p.Cfg.RegisterReloadCallback(func(_, _ string) { p.checkHash() })

	return nil
}

// checkHash checks the hash of the configured list of peers and calls any registered
// callbacks in separate goroutines if the hash has changed.
func (p *FilePeers) checkHash() {
	p.mut.Lock()
	newHash := hashList(p.Cfg.GetPeers())
	var callbacks []func()
	if newHash != p.hash {
		p.hash = newHash
		callbacks = slices.Clone(p.callbacks)
	}
	p.mut.Unlock()

	for _, cb := range callbacks {
		go cb()
	}
}

func (p *FilePeers) Ready() error {
	return nil
}
