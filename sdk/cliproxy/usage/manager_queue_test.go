package usage

import (
	"context"
	"sync"
	"testing"
	"time"
)

type blockingPlugin struct {
	release chan struct{}
	mu      sync.Mutex
	got     int
}

func (p *blockingPlugin) HandleUsage(context.Context, Record) {
	<-p.release
	p.mu.Lock()
	p.got++
	p.mu.Unlock()
}

func (p *blockingPlugin) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.got
}

// A slow plugin must produce a backlog, never dropped records (billing depends on it).
func TestManagerKeepsAllRecordsWhenPluginIsSlow(t *testing.T) {
	m := NewManager(8)
	plugin := &blockingPlugin{release: make(chan struct{})}
	m.Register(plugin)
	m.Start(context.Background())
	defer m.Stop()

	const total = backlogWarnThreshold + 50
	for i := 0; i < total; i++ {
		m.Publish(context.Background(), Record{RequestID: "r", Provider: "p"})
	}
	if got := m.QueueLen(); got < total-1 {
		t.Fatalf("QueueLen() = %d, want at least %d (records must not be dropped)", got, total-1)
	}
	close(plugin.release)
	deadline := time.Now().Add(5 * time.Second)
	for plugin.count() < total && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := plugin.count(); got != total {
		t.Fatalf("delivered %d records, want %d", got, total)
	}
	deadline = time.Now().Add(2 * time.Second)
	for m.QueueLen() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	m.mu.Lock()
	released := m.queue == nil
	m.mu.Unlock()
	if !released {
		t.Fatal("drained queue still holds its backing array")
	}
}
