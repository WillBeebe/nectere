package cogitamus

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faricore/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

type scaleReader struct {
	participant
	head [25]float32
}

func scaleIdentity() (participant, error) {
	k, err := nex.NewIdentity()
	if err != nil {
		return participant{}, err
	}
	p, err := k.Public()
	return participant{k, p}, err
}

// BenchmarkReaderScale measures batches, not extrapolated per-reader latency.
// Run: go test ./internal/cogitamus -run '^$' -bench '^BenchmarkReaderScale$' -benchtime=10x -count=1
// The encoder/network and embedded checkpoint are shared; each identity and
// head array is independent, cycling replicas of the three trained heads.
// Heap delta is after GC before and after setup; it includes identities, head
// copies and runtime noise, not just weights. B/op is total transient allocation.
// At most four exchanges run concurrently, each with fresh streams and signatures.
func BenchmarkReaderScale(b *testing.B) {
	listener()
	heads := graphHeads()
	for _, width := range []int{1, 2, 3, 4, 12, 100} {
		b.Run(fmt.Sprintf("readers_%d", width), func(b *testing.B) {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			host, err := scaleIdentity()
			if err != nil {
				b.Fatal(err)
			}
			readers := make([]scaleReader, width)
			for i := range readers {
				readers[i].participant, err = scaleIdentity()
				if err != nil {
					b.Fatal(err)
				}
				readers[i].head = heads[i%len(heads)]
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
			b.ReportAllocs()
			b.ResetTimer()
			start := time.Now()
			for iteration := 0; iteration < b.N; iteration++ {
				var wg sync.WaitGroup
				sem := make(chan struct{}, 4)
				errs := make([]error, width)
				for i := range readers {
					sem <- struct{}{}
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						defer func() { <-sem }()
						reader := &readers[i]
						call := fmt.Sprintf("scale-%d-%d-%d", width, iteration, i)
						tx, e := stream.NewV1(call, vocabulary, host.pub, reader.pub)
						if e != nil {
							errs[i] = e
							return
						}
						rx, e := stream.NewV1(call, vocabulary, host.pub, reader.pub)
						if e != nil {
							errs[i] = e
							return
						}
						in, e := deliver(host, tx, rx, []uint16{exploreOp, 6, 0, 3, 1})
						if e != nil {
							errs[i] = e
							return
						}
						best := 0
						var bestScore float32
						for j := 1; j < len(in.Tokens); j += 2 {
							var features [24]float32
							listener().encode(1+int(in.Tokens[j]), firstAxis, &features)
							listener().encode(1+int(in.Tokens[j+1]), pressure, &features)
							score := dot(reader.head[:24], features[:], reader.head[24])
							if j == 1 || score > bestScore {
								best, bestScore = (j-1)/2, score
							}
						}
						out, e := deliver(reader.participant, rx, tx, []uint16{exploreOp, uint16(best)})
						if e == nil && (len(out.Tokens) != 2 || out.Tokens[0] != exploreOp || out.Tokens[1] > 1) {
							e = fmt.Errorf("invalid reply: %v", out.Tokens)
						}
						errs[i] = e
					}(i)
				}
				wg.Wait()
				for _, e := range errs {
					if e != nil {
						b.Fatal(e)
					}
				}
			}
			elapsed := time.Since(start)
			b.StopTimer()
			b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N), "batch-ns")
			b.ReportMetric(float64(retained), "retained-B")
			b.ReportMetric(float64(32*9+32+24*32+24), "shared-encoder-weights")
			b.ReportMetric(float64(width*25), "reader-weights")
			runtime.KeepAlive(readers)
			runtime.KeepAlive(host)
		})
	}
}
