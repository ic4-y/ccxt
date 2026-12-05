package ccxt

import (
	"sync"
	"sync/atomic"
	"testing"
)

// TestWSClientGetOrCreateConcurrent exercises the ws client registry from many
// goroutines. Concurrent Watch* calls on one exchange reach Client() together;
// the unguarded map crashed the process with "concurrent map writes". Run with
// -race: the registry mutex must create exactly one client per URL and return
// the same instance to every caller.
func TestWSClientGetOrCreateConcurrent(t *testing.T) {
	exchange := &BaseExchange{}

	const goroutines = 32
	results := make([]any, goroutines)
	var creates atomic.Int64
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			results[i] = exchange.wsClientGetOrCreate("wss://example", func() any {
				creates.Add(1)
				return &struct{}{}
			})
		}(i)
	}
	wg.Wait()

	if got := creates.Load(); got != 1 {
		t.Fatalf("created %d clients for one URL, want 1", got)
	}
	first := results[0]
	for i, result := range results {
		if result != first {
			t.Fatalf("result %d = %p, want the same client %p", i, result, first)
		}
	}
}
