package sim

// Throwaway, for #813 (not for merge): the heap at each step of a run's
// end, after a GC, and the largest live allocation sites at the largest.

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
)

var (
	memMarks   []string
	memMaxLive uint64
	memTop     string
	memLastSys uint64
)

func memMark(phase string) {
	var pre runtime.MemStats
	runtime.ReadMemStats(&pre)
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	memMarks = append(memMarks, fmt.Sprintf("%s: live %d MiB (before GC %d), heap sys %d MiB (+%d since last mark), released %d MiB, sys %d MiB, allocated %d MiB in all, %d GCs",
		phase, ms.HeapAlloc>>20, pre.HeapAlloc>>20, ms.HeapSys>>20, int64(ms.HeapSys-memLastSys)>>20, ms.HeapReleased>>20, ms.Sys>>20, ms.TotalAlloc>>20, ms.NumGC))
	memLastSys = ms.HeapSys
	if ms.HeapAlloc > memMaxLive {
		memMaxLive = ms.HeapAlloc
		memTop = phase + "\n" + memTopSites(25)
	}
}

func memTopSites(k int) string {
	n, _ := runtime.MemProfile(nil, true)
	recs := make([]runtime.MemProfileRecord, n+64)
	n, ok := runtime.MemProfile(recs, true)
	if !ok {
		return "memprofile: too few records"
	}
	recs = recs[:n]
	slices.SortFunc(recs, func(a, b runtime.MemProfileRecord) int {
		return int(b.InUseBytes() - a.InUseBytes())
	})
	var out strings.Builder
	for i := range min(k, len(recs)) {
		r := &recs[i]
		fmt.Fprintf(&out, "  %d MiB in use (%d objects):", r.InUseBytes()>>20, r.InUseObjects())
		frames := runtime.CallersFrames(r.Stack())
		for j := 0; j < 8; j++ {
			f, more := frames.Next()
			name := f.Function
			if i := strings.LastIndex(name, "/"); i >= 0 {
				name = name[i+1:]
			}
			fmt.Fprintf(&out, " < %s:%d", name, f.Line)
			if !more {
				break
			}
		}
		out.WriteString("\n")
	}
	return out.String()
}

// memReport is the marks so far and the top sites at the largest, which
// it then forgets.
func memReport() string {
	s := "heap marks:\n  " + strings.Join(memMarks, "\n  ") + "\nlargest live heap at: " + memTop
	memMarks, memMaxLive, memTop = nil, 0, ""
	return s
}
