//go:build sim

package sim

import (
	"google.golang.org/grpc/experimental"
	"google.golang.org/grpc/mem"
)

// Under gosim the run's gRPC clients take their messages' buffers from the
// heap and leave them there for the collector (#813). A sync.Pool never
// lets go of what it holds under gosim (its pool cleanup is a no-op), so
// gRPC's default pool, which its transport and its proto codec take every
// buffer from, kept each one at its largest for the rest of the process:
// a 160 MB TestAgedBulk run held its final reads' three answers of the
// whole keyspace, 458 MiB, to its end. Outside gosim a pool lets go of
// its buffers at each collection.
func init() { experimental.SetDefaultBufferPool(mem.NopBufferPool{}) }
