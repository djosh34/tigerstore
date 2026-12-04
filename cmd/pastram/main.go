// Command pastram measures a memory-limited cluster. The runner owns the
// processes and cgroups; this command owns the expected value of every key.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/djosh34/tigerstore/internal/k8ssize"
)

type config struct {
	endpoints, out, mode string
	bytes                int64
	duration             time.Duration
	// valueScale multiplies every value's size: the same value bytes in
	// fewer keys, so that tigerstore's key cap, which bounds the keys a
	// memory budget holds, leaves room past them (#1036's ruling (a)).
	valueScale int
	// budget is the server's memory budget, named when the key cap
	// refuses the preload; 0 when it has none (etcd).
	budget int64
}

type measurement struct {
	Phase        string  `json:"phase"`
	Objects      int     `json:"objects"`
	LiveBytes    int64   `json:"live_bytes"`
	Calls        int     `json:"calls"`
	Seconds      float64 `json:"seconds"`
	OpsPerSecond float64 `json:"ops_per_second"`
	P50Us        int64   `json:"p50_us"`
	P99Us        int64   `json:"p99_us"`
	Failure      string  `json:"failure,omitempty"`
}

type workload struct {
	cfg     config
	cl      *clientv3.Client
	rows    []int
	objects int
	live    int64
	rng     *rand.Rand
	latency []int64
	scale   int // cfg.valueScale, at least 1
}

func main() {
	var c config
	flag.StringVar(&c.endpoints, "endpoints", "http://127.0.0.1:20100", "comma-separated endpoints")
	flag.StringVar(&c.out, "out", "past-ram", "report directory")
	flag.StringVar(&c.mode, "mode", "proof", "proof, max, cache or check")
	flag.Int64Var(&c.bytes, "bytes", 3*(512<<20), "minimum live value bytes before mixed load")
	flag.DurationVar(&c.duration, "duration", 3*time.Minute, "mixed-load measurement")
	flag.IntVar(&c.valueScale, "value-scale", 1, "multiply every value's size by this")
	flag.Int64Var(&c.budget, "budget", 0, "the server's memory budget, for the key cap's refusal; 0 for none")
	flag.Parse()
	if err := run(c); err != nil {
		if _, writeErr := fmt.Fprintln(os.Stderr, err); writeErr != nil {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

func run(c config) (err error) {
	if c.mode == "check" {
		return checkRecorded(c.out)
	}
	if c.bytes <= 0 || c.duration <= 0 || c.valueScale <= 0 || (c.mode != "proof" && c.mode != "max" && c.mode != "cache") {
		return errors.New("need positive bytes, duration and value scale, mode proof, max or cache")
	}
	if err := os.MkdirAll(c.out, 0o755); err != nil {
		return err
	}
	cl, err := clientv3.New(clientv3.Config{Endpoints: strings.Split(c.endpoints, ","), DialTimeout: 10 * time.Second, MaxCallRecvMsgSize: 8 << 20})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cl.Close()) }()
	w := &workload{cfg: c, cl: cl, rng: rand.New(rand.NewPCG(148, 7)), scale: max(c.valueScale, 1)}
	for i, b := range k8ssize.Buckets {
		for range b.Count {
			w.rows = append(w.rows, i)
		}
	}
	if err := w.preload(); err != nil {
		return err
	}
	// A linearizable count through each member waits for its apply path.
	// All three must have the complete preload before the kill timer starts.
	if err := w.eachMember(func(one *clientv3.Client) error { return w.count(one) }); err != nil {
		return fmt.Errorf("preload: %w", err)
	}
	var recorded *recordedLoad
	if c.mode == "proof" {
		recorded, err = startRecorded(cl)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, recorded.close(), recorded.save(c.out)) }()
	}
	// The runner kills and restarts a node after this marker, during mixed load.
	if err := os.WriteFile(filepath.Join(c.out, "ready"), []byte("mixed\n"), 0o644); err != nil {
		return err
	}
	if err := waitMarker(filepath.Join(c.out, "mixed-started")); err != nil {
		return err
	}
	if err := w.mixedLoad(recorded); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(c.out, "mixed-done"), []byte("done\n"), 0o644); err != nil {
		return err
	}
	if err := waitMarker(filepath.Join(c.out, "mixed-sampled")); err != nil {
		return err
	}
	if recorded != nil {
		if err := recorded.finish(c.out); err != nil {
			return err
		}
	}
	// A paginated scan through each member checks exact bytes against our
	// generated history, not against another replica or a server hash.
	if err := w.eachMember(w.verify); err != nil {
		return errors.Join(err, w.report(measurement{Phase: "verify-failed", Failure: err.Error()}))
	}
	return w.report(measurement{Phase: "verified", Objects: w.objects, LiveBytes: w.live})
}

// batchObjects and batchBytes bound a preload Txn: 64 objects, and no
// more value bytes than fit well within both servers' 1.5 MiB request
// limit, which 64 values scaled up can pass.
const (
	batchObjects = 64
	batchBytes   = 1 << 20
)

// batch is how many objects from first the next preload Txn writes, and
// their value bytes: at least one, at most batchObjects, and no more than
// batchBytes past the first.
func (w *workload) batch(first int) (n int, bytes int64) {
	for n < batchObjects {
		size := int64(len(w.value(first + n)))
		if n > 0 && bytes+size > batchBytes {
			break
		}
		n, bytes = n+1, bytes+size
	}
	return n, bytes
}

// alarmState is what the alarm list showed after a NOSPACE refusal.
type alarmState int

const (
	noAlarm alarmState = iota // no NOSPACE alarm raised: the key cap's refusal
	alarmRaised
	alarmUnknown // the alarm list could not be read
)

// preloadFailure is the error a refused preload write ends the run with.
// tigerstore's key cap answers NOSPACE and raises no alarm (#998), where a
// full disk or quota raises the NOSPACE alarm: NOSPACE from a server with a
// memory budget and no such alarm is the key cap's, and the run says so.
// The proof and cache preloads must stay under it, and fail; max mode
// ends there, which scripts/past-ram.py classifies by this message
// (KEY_CAP_REFUSAL, #1036's rulings (a) and (1)).
func (w *workload) preloadFailure(err error, alarm alarmState) error {
	if w.cfg.budget <= 0 || !errors.Is(err, rpctypes.ErrNoSpace) {
		return err
	}
	switch alarm {
	case alarmRaised:
		return fmt.Errorf("the preload hit NOSPACE at %d objects and %d value bytes with a NOSPACE alarm raised: not the key cap: %w", w.objects, w.live, err)
	case alarmUnknown:
		return fmt.Errorf("the preload hit NOSPACE at %d objects and %d value bytes, and the alarm list could not be read: %w", w.objects, w.live, err)
	case noAlarm:
	}
	return fmt.Errorf("the preload hit NOSPACE at %d objects and %d value bytes, with no NOSPACE alarm raised: tigerstore's key cap, at its memory budget of %d bytes, refuses new keys past its tables' line (#998); the preload must stay under it, in fewer larger values (-value-scale %d now): %w",
		w.objects, w.live, w.cfg.budget, w.scale, err)
}

// alarm reads whether the cluster raised a NOSPACE alarm.
func (w *workload) alarm() alarmState {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := w.cl.AlarmList(ctx)
	if err != nil {
		return alarmUnknown
	}
	for _, a := range r.Alarms {
		if a.Alarm == pb.AlarmType_NOSPACE {
			return alarmRaised
		}
	}
	return noAlarm
}

// preload writes objects, a batch a Txn, until they hold the live bytes
// the run asks for, or, in max mode, until a write fails.
func (w *workload) preload() error {
	start := time.Now()
	progress := func(phase string) measurement {
		return measurement{Phase: phase, Objects: w.objects, LiveBytes: w.live, Seconds: time.Since(start).Seconds()}
	}
	for w.cfg.mode == "max" || w.live < w.cfg.bytes {
		n, added := w.batch(w.objects)
		ops := make([]clientv3.Op, 0, n)
		for i := w.objects; i < w.objects+n; i++ {
			ops = append(ops, clientv3.OpPut(w.key(i), string(w.value(i))))
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := w.cl.Txn(ctx).Then(ops...).Commit()
		cancel()
		if err != nil {
			if w.cfg.budget > 0 && errors.Is(err, rpctypes.ErrNoSpace) {
				err = w.preloadFailure(err, w.alarm())
			}
			m := progress("preload-failed")
			m.Failure = err.Error()
			return errors.Join(err, w.report(m))
		}
		before := w.objects
		w.objects += len(ops)
		w.live += added
		if err := writeAtomic(filepath.Join(w.cfg.out, "last-acknowledged.json"), progress("preload")); err != nil {
			return err
		}
		if w.objects/8192 != before/8192 {
			if err := w.report(progress("preload")); err != nil {
				return err
			}
		}
	}
	return w.report(progress("preloaded"))
}

// writeAtomic writes v as JSON to path through a temporary file.
func writeAtomic(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if err := os.WriteFile(path+".tmp", b, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

// eachMember runs f with a client of each member alone.
func (w *workload) eachMember(f func(*clientv3.Client) error) error {
	for _, endpoint := range w.cl.Endpoints() {
		one, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 10 * time.Second, MaxCallRecvMsgSize: 8 << 20})
		if err != nil {
			return err
		}
		if err := errors.Join(f(one), one.Close()); err != nil {
			return fmt.Errorf("%s: %w", endpoint, err)
		}
	}
	return nil
}

// count checks that cl's member holds every preloaded object.
func (w *workload) count(cl *clientv3.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r, err := cl.Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		return err
	}
	if r.Count != int64(w.objects) {
		return fmt.Errorf("%d objects, want %d", r.Count, w.objects)
	}
	return nil
}

// mixedLoad reads for the run's duration, with the recorded load, if
// any, beside it, and reports the reads' rate and latency.
func (w *workload) mixedLoad(recorded *recordedLoad) error {
	start := time.Now()
	if recorded != nil {
		first := recorded.call(recorded.clients[0], 50, &pb.PutRequest{Key: []byte(proofPrefix + "start"), Value: []byte("recording")})
		if first.Err != nil {
			return fmt.Errorf("start marker: %v", first.Err)
		}
		recorded.start()
	}
	for time.Since(start) < w.cfg.duration {
		at := time.Now()
		if err := w.mixed(); err != nil {
			return errors.Join(err, w.report(measurement{Phase: "mixed-failed", Objects: w.objects, LiveBytes: w.live, Failure: err.Error()}))
		}
		w.latency = append(w.latency, time.Since(at).Microseconds())
	}
	if recorded != nil {
		recorded.stopTraffic()
	}
	seconds := time.Since(start).Seconds()
	if len(w.latency) == 0 {
		return errors.New("mixed interval completed no bulk requests")
	}
	slices.Sort(w.latency)
	return w.report(measurement{
		Phase: "mixed", Objects: w.objects, LiveBytes: w.live, Calls: len(w.latency), Seconds: seconds,
		OpsPerSecond: float64(len(w.latency)) / seconds, P50Us: w.latency[len(w.latency)/2], P99Us: w.latency[(len(w.latency)-1)*99/100],
	})
}

// The controller samples before load starts and after it ends. Verification
// waits so its disk reads cannot enter the cache experiment's measurement.
func waitMarker(path string) error {
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		_, err := os.Stat(path)
		if err == nil {
			return nil
		}
		if !os.IsNotExist(err) || time.Now().After(deadline) {
			return fmt.Errorf("waiting for controller marker %s: %w", path, err)
		}
	}
}

func (w *workload) bucket(i int) k8ssize.Bucket {
	return k8ssize.Buckets[w.rows[i%len(w.rows)]]
}

func (w *workload) key(i int) string {
	return fmt.Sprintf("/registry/%s/past-ram/%09d", w.bucket(i).Resource, i)
}

func (w *workload) value(i int) []byte {
	var seed [16]byte
	binary.LittleEndian.PutUint64(seed[:8], uint64(i))
	sum := sha256.Sum256(seed[:])
	v := make([]byte, w.bucket(i).Size*max(w.scale, 1))
	for at := 0; at < len(v); at += len(sum) {
		copy(v[at:], sum[:])
	}
	return v
}

func (w *workload) check(k, v []byte) error {
	var i int
	if _, err := fmt.Sscanf(string(k[strings.LastIndexByte(string(k), '/')+1:]), "%d", &i); err != nil {
		return err
	}
	if i < 0 || i >= w.objects || string(k) != w.key(i) || !bytes.Equal(v, w.value(i)) {
		return fmt.Errorf("value mismatch for %q", k)
	}
	return nil
}

// mixed reads the preloaded keys, which nothing changes: point reads and
// one bounded LIST in five. The cache mode only reads, eight in ten from
// the first percent of the keys.
func (w *workload) mixed() error {
	i := w.rng.IntN(w.objects)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	list := w.rng.IntN(5) == 4
	if w.cfg.mode == "cache" {
		list = false
		if w.rng.IntN(10) < 8 {
			i = w.rng.IntN(max(1, w.objects/100))
		}
	}
	if list {
		r, err := w.cl.Get(ctx, w.key(i), clientv3.WithRange("/registry0"), clientv3.WithLimit(32))
		if err != nil {
			return err
		}
		for _, kv := range r.Kvs {
			if err := w.check(kv.Key, kv.Value); err != nil {
				return err
			}
		}
		return nil
	}
	r, err := w.cl.Get(ctx, w.key(i))
	if err != nil {
		return err
	}
	if len(r.Kvs) != 1 {
		return fmt.Errorf("missing key %s", w.key(i))
	}
	return w.check(r.Kvs[0].Key, r.Kvs[0].Value)
}

// spans are verify's scans: runs of objects of one resource, at most 128
// and, past the first, no more than batchBytes of values, so that eight at
// once stay within a client's room. Scaled values took a 128-object scan
// of configmaps to several MB, which tigerstore refused as too many
// requests (#1036's dispatched ci).
func (w *workload) spans() [][2]int {
	var spans [][2]int
	for first := 0; first < w.objects; {
		end, bytes := first+1, int64(len(w.value(first)))
		for end < min(first+128, w.objects) && w.bucket(end).Resource == w.bucket(first).Resource {
			size := int64(len(w.value(end)))
			if bytes+size > batchBytes {
				break
			}
			end, bytes = end+1, bytes+size
		}
		spans = append(spans, [2]int{first, end})
		first = end
	}
	return spans
}

func (w *workload) verify(cl *clientv3.Client) error {
	spans := w.spans()
	type scanResult struct {
		count int
		live  int64
		err   error
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	results := make(chan scanResult, 8)
	for worker := range 8 {
		go func() {
			var result scanResult
			defer func() { results <- result }()
			for i := worker; i < len(spans); i += 8 {
				callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				span := spans[i]
				r, err := cl.Get(callCtx, w.key(span[0]), clientv3.WithRange(w.key(span[1]-1)+"\x00"))
				cancel()
				if err != nil {
					result.err = err
					stop()
					return
				}
				for _, kv := range r.Kvs {
					if err := w.check(kv.Key, kv.Value); err != nil {
						result.err = err
						stop()
						return
					}
					result.count++
					result.live += int64(len(kv.Value))
				}
			}
		}()
	}
	var count int
	var live int64
	var scanErr error
	for range 8 {
		r := <-results
		count += r.count
		live += r.live
		scanErr = errors.Join(scanErr, r.err)
	}
	if scanErr != nil {
		return scanErr
	}
	want := w.objects
	if count != want || live != w.live {
		return fmt.Errorf("scan got %d objects, %d bytes; want %d, %d", count, live, want, w.live)
	}
	countCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r, err := cl.Get(countCtx, "/registry/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		return err
	}
	if r.Count != int64(want) {
		return fmt.Errorf("unexpected keys: total count %d, expected %d", r.Count, want)
	}
	return nil
}

func (w *workload) report(m measurement) (err error) {
	f, err := os.OpenFile(filepath.Join(w.cfg.out, "progress.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err := json.NewEncoder(f).Encode(m); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(m)
}
