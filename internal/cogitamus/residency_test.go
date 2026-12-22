package cogitamus

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/stream"
)

// Measure resident idle readers, and a synchronized point in a real batch with
// every request verified and every reply still pending. Run each width in a
// fresh Go test process. HeapAlloc + StackInuse excludes executable and OS RSS.
func BenchmarkReaderResidency(b *testing.B) {
	listener()
	heads := graphHeads()
	host, err := scaleIdentity()
	if err != nil {
		b.Fatal(err)
	}
	mem := func() runtime.MemStats {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m
	}
	for _, width := range []int{1, 2, 3, 4, 12, 100, 100000} {
		b.Run(fmt.Sprintf("width_%d", width), func(b *testing.B) {
			for range b.N {
				base := mem()
				readers := make([]scaleReader, width)
				for i := range readers {
					identity, err := scaleIdentity()
					if err != nil {
						b.Fatal(err)
					}
					readers[i] = scaleReader{identity, heads[i%len(heads)]}
				}
				idle := mem()
				b.ReportMetric(float64(int64(idle.HeapAlloc)-int64(base.HeapAlloc)), "idle-heap-B")
				if width <= 100 {
					var ready, done sync.WaitGroup
					ready.Add(width)
					done.Add(width)
					release := make(chan struct{})
					for i := range readers {
						go func() {
							defer done.Done()
							reader := &readers[i]
							id := fmt.Sprintf("residency-%d-%d", width, i)
							tx, err := stream.NewV1(id, vocabulary, host.pub, reader.pub)
							if err != nil {
								ready.Done()
								b.Error(err)
								return
							}
							rx, err := stream.NewV1(id, vocabulary, host.pub, reader.pub)
							if err != nil {
								ready.Done()
								b.Error(err)
								return
							}
							request, err := deliver(host, tx, rx, []uint16{exploreOp, 6, 0, 3, 1})
							ready.Done()
							<-release
							if err != nil {
								b.Error(err)
								return
							}
							slot, err := rankWithHead(reader.head, request.Tokens[1:])
							if err != nil {
								b.Error(err)
								return
							}
							_, err = deliver(reader.participant, rx, tx, []uint16{exploreOp, uint16(slot)})
							if err != nil {
								b.Error(err)
							}
						}()
					}
					ready.Wait()
					active := mem()
					close(release)
					done.Wait()
					b.ReportMetric(float64(int64(active.HeapAlloc)-int64(base.HeapAlloc)), "open-heap-B")
					b.ReportMetric(float64(int64(active.StackInuse)-int64(base.StackInuse)), "open-stack-B")
				}
				runtime.KeepAlive(readers)
			}
		})
	}
}
