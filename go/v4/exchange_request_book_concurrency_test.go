package ccxt

import (
	"sync"
	"testing"
)

// TestRequestBookConcurrentAccess exercises the request book from concurrent
// fetch goroutines. fetch2Body calls SetLastRestRequestTimestamp/SetLastRequest
// from independent Fetch2Async goroutines, while readers use the GetLast_*
// accessors; the bookkeeping fields are one shared snapshot and must not be
// read and written without a lock. Run with -race: without requestBookMu the
// writers race each other and the readers.
func TestRequestBookConcurrentAccess(t *testing.T) {
	const (
		writers    = 8
		readers    = 8
		iterations = 100
	)
	exchange := &BaseExchange{}
	var wg sync.WaitGroup
	wg.Add(writers + readers)

	for w := 0; w < writers; w++ {
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				switch (w + i) % 4 {
				case 0:
					exchange.handOffRequestBook(requestBookOp{kind: requestBookStamp, stamp: int64(i)})
				case 1:
					exchange.handOffRequestBook(requestBookOp{
						kind: requestBookRequest,
						request: map[string]any{
							"headers": map[string]any{"x-writer": w},
							"body":    "body",
							"url":     "https://example.invalid",
						},
					})
				case 2:
					exchange.handOffRequestBook(requestBookOp{
						kind:    requestBookResponse,
						headers: map[string]any{"x-writer": w},
					})
				case 3:
					exchange.handOffRequestBook(requestBookOp{kind: requestBookReset})
				}
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				_ = exchange.readRequestBook()
				_ = exchange.GetLast_http_response()
			}
		}()
	}

	wg.Wait()
}
