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
	if strings.Contains(phase, "after its shutdown") || phase == "before the cold restarts" {
		cur := memSites()
		if memPrevSites != nil {
			memMarks = append(memMarks, "  change in live sites since "+memPrevPhase+":\n"+memSiteDiff(memPrevSites, cur, 12))
		}
		memPrevSites, memPrevPhase = cur, phase
	}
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

var (
	memPrevSites *memSiteSet
	memPrevPhase string
)

// memSiteSet is bytes in use by stack, with the stacks in order of
// insertion: ranging over a map under gosim draws from the run's stream.
type memSiteSet struct {
	m    map[string]int64
	keys []string
}

// memSites is the bytes in use by stack, its first ten frames.
func memSites() *memSiteSet {
	n, _ := runtime.MemProfile(nil, true)
	recs := make([]runtime.MemProfileRecord, n+64)
	n, _ = runtime.MemProfile(recs, true)
	out := &memSiteSet{m: map[string]int64{}}
	for _, r := range recs[:n] {
		if r.InUseBytes() == 0 {
			continue
		}
		var key strings.Builder
		frames := runtime.CallersFrames(r.Stack())
		for j := 0; j < 10; j++ {
			f, more := frames.Next()
			name := f.Function
			if i := strings.LastIndex(name, "/"); i >= 0 {
				name = name[i+1:]
			}
			fmt.Fprintf(&key, " < %s:%d", name, f.Line)
			if !more {
				break
			}
		}
		k := key.String()
		if _, ok := out.m[k]; !ok {
			out.keys = append(out.keys, k)
		}
		out.m[k] += r.InUseBytes()
	}
	return out
}

// memSiteDiff is the k largest growths from a to b.
func memSiteDiff(a, b *memSiteSet, k int) string {
	type d struct {
		site string
		by   int64
	}
	var ds []d
	for _, site := range b.keys {
		if g := b.m[site] - a.m[site]; g > 1<<20 {
			ds = append(ds, d{site, g})
		}
	}
	slices.SortFunc(ds, func(x, y d) int { return int(y.by - x.by) })
	var out strings.Builder
	for i := range min(k, len(ds)) {
		fmt.Fprintf(&out, "    +%d MiB:%s\n", ds[i].by>>20, ds[i].site)
	}
	return out.String()
}

// memReport is the marks so far and the top sites at the largest, which
// it then forgets.
func memReport() string {
	s := "heap marks:\n  " + strings.Join(memMarks, "\n  ") + "\nlargest live heap at: " + memTop
	memMarks, memMaxLive, memTop, memPrevSites = nil, 0, "", nil
	return s
}
