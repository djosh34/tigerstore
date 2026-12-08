package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"

	"go.etcd.io/etcd/pkg/v3/flags"
	cconfig "go.etcd.io/etcd/server/v3/config"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/rafthttp"
	"go.etcd.io/etcd/server/v3/features"
	"go.uber.org/zap"
	"sigs.k8s.io/yaml"

	"github.com/djosh34/tigerstore/internal/core"
	"github.com/djosh34/tigerstore/internal/wl"
)

// The command line is etcd v3.7.2's (server/etcdmain/config.go): every
// flag of embed.Config with its default, the same names in ETCD_*
// environment variables for the flags not given, or a YAML
// --config-file instead of both, checked by embed.Config.Validate. On
// top come tigerstore's own flags, which a configuration file may set
// too.

// ignoredFlags are the flags etcd accepts and ignores, from etcd v2.
var ignoredFlags = []string{
	"cluster-active-size", "cluster-remove-delay", "cluster-sync-interval", "config", "force",
	"max-result-buffer", "max-retry-attempts", "peer-heartbeat-interval", "peer-election-timeout",
	"retry-interval", "snapshot", "v", "vv", "test.coverprofile", "test.outputdir",
}

// deprecatedFlags are etcd's flags that it warns about when set.
var deprecatedFlags = map[string]string{
	"max-snapshots":  "--max-snapshots is deprecated in 3.6 and will be decommissioned in 3.8.",
	"v2-deprecation": "--v2-deprecation is deprecated and scheduled for removal in v3.8. The default value is enforced, ignoring user input.",
}

// errHelp and errUsage end the command after --help, which exits 0, and a
// flag that does not parse, which exits 2, as in etcd.
var (
	errHelp  = errors.New("help requested")
	errUsage = errors.New("bad usage")
)

// errRetiredKey refuses a configuration file's key of a flag tigerstore
// no longer takes, as the command line refuses the flag (#742):
// retiredKeys.
var errRetiredKey = errors.New("a configuration file sets a key tigerstore no longer takes")

// retiredKeys are the keys of the old engine's flags that wl would drop.
var retiredKeys = []string{"unsafe-window-bytes", "unsafe-checkpoint-bytes"}

// errMaxRequestBytes refuses a --max-request-bytes above
// wl.MaxRequestBytes, etcd's default: wl's buffers, batches, peer frames
// and checkpoints are sized for requests of that size at most (#947).
var errMaxRequestBytes = errors.New("--max-request-bytes is too large")

// errMaxTxnOps refuses a --max-txn-ops above wl.MaxTxnOpsCeiling.
var errMaxTxnOps = errors.New("--max-txn-ops is too large")

// errLeaseCheckpoint refuses etcd's LeaseCheckpoint feature gate: wl has
// no lease checkpoints (#758, #961), and a gate it reported on while
// ignoring it claimed a feature it doesn't have.
var errLeaseCheckpoint = errors.New("the LeaseCheckpoint feature gate is not supported")

// config is a command line's configuration.
type config struct {
	ec           embed.Config
	fs           *flag.FlagSet
	configFile   string
	printVersion bool
	clusterState *flags.SelectiveStringValue
	fallback     *flags.SelectiveStringValue
	v2deprecated *flags.SelectiveStringsValue
	// defaultCluster is --initial-cluster's default, which etcd replaces
	// when only --name is set.
	defaultCluster string
	// own are tigerstore's flags.
	own ownFlags
}

// ownFlags are tigerstore's flags, also the keys of a configuration
// file.
type ownFlags struct {
	DiskBudget   int64 `json:"disk-budget-bytes"`
	MemoryBudget int64 `json:"memory-budget-bytes"`
	// The unsafe sizes are for tests: a small ring of small segments
	// formats no gigabytes, and checkpoints, cuts and wraps with little
	// data, as a node checkpoints at least every quarter of its ring. wl keeps
	// entries for followers by count, not by bytes, so the old engine's
	// --unsafe-window-bytes and --unsafe-checkpoint-bytes are gone: a
	// flag wl would drop is refused, as etcd refuses a flag it doesn't
	// take (#742).
	UnsafeSegment int64 `json:"unsafe-segment-bytes"`
	UnsafeLogRing int64 `json:"unsafe-log-ring-bytes"`
	// UnsafeLogArchive keeps every segment the ring lets go of, so that a
	// test reads the whole log back, as chaos does (#948).
	UnsafeLogArchive string `json:"unsafe-log-archive-dir"`
}

func newConfig(stderr io.Writer) *config {
	c := &config{
		ec:           *embed.NewConfig(),
		fs:           flag.NewFlagSet("tigerstore", flag.ContinueOnError),
		clusterState: flags.NewSelectiveStringValue(embed.ClusterStateFlagNew, embed.ClusterStateFlagExisting),
		fallback:     flags.NewSelectiveStringValue("exit", "proxy"),
		v2deprecated: flags.NewSelectiveStringsValue(string(cconfig.V2Depr1WriteOnly), string(cconfig.V2Depr1WriteOnlySkipCheck), string(cconfig.V2Depr1WriteOnlyDrop), string(cconfig.V2Depr2Gone)),
	}
	fs := c.fs
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprintln(stderr, usage) } //nolint:errcheck // usage goes to the terminal
	c.ec.AddFlags(fs)
	fs.Lookup("memory-mlock").Usage = "Enable to lock the node's pages in memory, each as it is first touched. The limit on locked memory (ulimit -l) must cover the process's whole size, every reservation it maps, about 69 GiB at a 3 GiB budget, or the node needs CAP_IPC_LOCK; a locked node's slab keeps 48 GiB, so at most 24 GiB of records stay in memory, whatever --memory-budget-bytes"
	c.defaultCluster = c.ec.InitialCluster
	fs.StringVar(&c.configFile, "config-file", "", "Path to the server configuration file. Note that if a configuration file is provided, other command line flags and environment variables will be ignored.")
	fs.Var(c.fallback, "discovery-fallback", fmt.Sprintf("Valid values include %q", c.fallback.Valids()))
	fs.Var(c.clusterState, "initial-cluster-state", "Initial cluster state ('new' when bootstrapping a new cluster or 'existing' when adding new members to an existing cluster). After successful initialization (bootstrapping or adding), flag is ignored on restarts.")
	fs.Var(c.v2deprecated, "v2-deprecation", fmt.Sprintf("v2store deprecation stage: %q. Deprecated and scheduled for removal in v3.8. The default value is enforced, ignoring user input.", c.v2deprecated.Valids()))
	fs.BoolVar(&c.printVersion, "version", false, "Print the version and exit.")
	for _, name := range ignoredFlags {
		fs.Var(&flags.IgnoredFlag{Name: name}, name, "")
	}
	fs.Int64Var(&c.own.DiskBudget, "disk-budget-bytes", 0, "bytes the data directory may take: the log's ring, formatted when the directory is made, takes half, and the rest is left to the checkpoints; at least 1 GiB, a ring of eight 64 MiB segments (0 means no budget: the ring is the quota's size, at least 512 MiB). A ring the disk's free space cannot hold is refused at start")
	fs.Int64Var(&c.own.MemoryBudget, "memory-budget-bytes", 0, "memory this node may use (default GOMEMLIMIT, else the cgroup's memory limit, else the host's memory); at least 164 MiB for a start of three members, more for more; a member add checks the budget of the node asked alone, so every member must be given the same; past 24 GiB the store's slab reserves twice the budget, at most 64 TiB, so that its records may take what the budget leaves them, only where the address-space (ulimit -v) and data-size (ulimit -d) limits are known unlimited, vm.overcommit_memory reads 0 or 1, and --memory-mlock is off: otherwise it keeps 48 GiB and at most 24 GiB of records")
	fs.Int64Var(&c.own.UnsafeSegment, "unsafe-segment-bytes", 0, "for tests only: the bytes of a segment of the log, a multiple of 4 KiB, which a data directory keeps from when it is made (0 means 64 MiB)")
	fs.Int64Var(&c.own.UnsafeLogRing, "unsafe-log-ring-bytes", 0, "for tests only: bytes of the log's ring, formatted when the data directory is made; the node checkpoints at least every quarter of it, and refuses to start on one too small for --max-request-bytes: the ring must hold two requests at the limit with their framing, a segment and a follower's margin, and the refusal names the largest limit it takes; give every member the same --max-request-bytes (0 means half the disk budget, else the quota)")
	fs.StringVar(&c.own.UnsafeLogArchive, "unsafe-log-archive-dir", "", "for tests only: a directory, off the member's disk, into which the log's ring copies each segment before it reuses its space, so that a test reads the whole log back; a copy that fails stops the node (empty means none)")
	return c
}

const usage = `Usage:

  tigerstore [flags]
    Start a tigerstore member, with etcd v3.7.2's flags.

  tigerstore --version
    Show the version of tigerstore.

  tigerstore -h | --help
    Show the help information about tigerstore.

  tigerstore snapshot restore <file> [options]
    Restore a member's data directory from an etcd snapshot file.

  tigerstore grpc-proxy start [options]
    Start etcd v3.7.2's gRPC proxy in front of the cluster.

  tigerstore gateway start [options]
    Start etcd v3.7.2's TCP gateway to the cluster.`

// parse parses the command line, the environment or the configuration
// file, as etcd's config.parse does, and validates the result. With
// --version it writes the version to stdout and returns errHelp.
func (c *config) parse(args []string, stdout io.Writer) error {
	switch err := c.fs.Parse(args); {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprintln(stdout, usage)      //nolint:errcheck // help goes to the terminal
		fmt.Fprintln(stdout, "\nFlags:") //nolint:errcheck // help goes to the terminal
		c.fs.SetOutput(stdout)
		c.fs.PrintDefaults()
		return errHelp
	case err != nil:
		return errUsage
	}
	if len(c.fs.Args()) != 0 {
		return fmt.Errorf("%q is not a valid flag", c.fs.Arg(0))
	}
	if c.printVersion {
		fmt.Fprintf(stdout, "tigerstore Version: %s\netcd Version: %s\nGit SHA: %s\nGo Version: %s\nGo OS/Arch: %s/%s\n", //nolint:errcheck // the version goes to the terminal
			version, core.ServerVersion, gitSHA(), runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return errHelp
	}
	// Whether a configuration file is used decides whether the other
	// environment variables are, so its own goes first.
	if c.configFile == "" {
		c.configFile = os.Getenv(flags.FlagToEnv("ETCD", "config-file"))
	}
	var err error
	if c.configFile != "" {
		err = c.fromFile(c.configFile)
	} else {
		err = c.fromCmdLine()
	}
	if err == nil && c.ec.MaxRequestBytes > wl.MaxRequestBytes {
		err = fmt.Errorf("%w: %d bytes; tigerstore takes requests of up to %d bytes, etcd's default", errMaxRequestBytes, c.ec.MaxRequestBytes, wl.MaxRequestBytes)
	}
	if err == nil && c.ec.MaxTxnOps > wl.MaxTxnOpsCeiling {
		err = fmt.Errorf("%w: %d operations; tigerstore takes Txns of up to %d operations", errMaxTxnOps, c.ec.MaxTxnOps, wl.MaxTxnOpsCeiling)
	}
	if err == nil && c.ec.ServerFeatureGate.Enabled(features.LeaseCheckpoint) {
		err = fmt.Errorf("%w: tigerstore has no lease checkpoints, so a new leader gives every lease its full TTL again; "+
			"leave the gate off (with AllAlpha=true, add LeaseCheckpoint=false,LeaseCheckpointPersist=false)", errLeaseCheckpoint)
	}
	c.ec.V2Deprecation = cconfig.V2DeprDefault
	if c.ec.WarningUnaryRequestDuration == 0 {
		c.ec.WarningUnaryRequestDuration = embed.DefaultWarningUnaryRequestDuration
	}
	if lg := c.ec.GetLogger(); lg != nil {
		for name := range c.ec.FlagsExplicitlySet {
			if msg, ok := deprecatedFlags[name]; ok {
				lg.Warn(msg)
			}
		}
	}
	return err
}

// fromCmdLine is etcd's configFromCmdLine.
func (c *config) fromCmdLine() error {
	lg, err := zap.NewProduction()
	if err != nil {
		return err
	}
	if v := os.Getenv("ETCD_VERSION"); v != "" {
		if err := os.Unsetenv("ETCD_VERSION"); err != nil {
			return err
		}
		lg.Warn("cannot set special environment variable", zap.String("key", "ETCD_VERSION"), zap.String("value", v))
	}
	if err := flags.SetFlagsFromEnv(lg, "ETCD", c.fs); err != nil {
		return err
	}
	if rafthttp.ConnReadTimeout < rafthttp.DefaultConnReadTimeout {
		rafthttp.ConnReadTimeout = rafthttp.DefaultConnReadTimeout
		lg.Info(fmt.Sprintf("raft-read-timeout increased to minimum value: %v", rafthttp.DefaultConnReadTimeout))
	}
	if rafthttp.ConnWriteTimeout < rafthttp.DefaultConnWriteTimeout {
		rafthttp.ConnWriteTimeout = rafthttp.DefaultConnWriteTimeout
		lg.Info(fmt.Sprintf("raft-write-timeout increased to minimum value: %v", rafthttp.DefaultConnWriteTimeout))
	}
	fs := c.fs
	c.ec.ListenPeerUrls = flags.UniqueURLsFromFlag(fs, "listen-peer-urls")
	c.ec.AdvertisePeerUrls = flags.UniqueURLsFromFlag(fs, "initial-advertise-peer-urls")
	c.ec.ListenClientUrls = flags.UniqueURLsFromFlag(fs, "listen-client-urls")
	c.ec.ListenClientHttpUrls = flags.UniqueURLsFromFlag(fs, "listen-client-http-urls")
	c.ec.AdvertiseClientUrls = flags.UniqueURLsFromFlag(fs, "advertise-client-urls")
	c.ec.ListenMetricsUrls = flags.UniqueURLsFromFlag(fs, "listen-metrics-urls")
	c.ec.DiscoveryCfg.Endpoints = flags.UniqueStringsFromFlag(fs, "discovery-endpoints")
	c.ec.CORS = flags.UniqueURLsMapFromFlag(fs, "cors")
	c.ec.HostWhitelist = flags.UniqueStringsMapFromFlag(fs, "host-whitelist")
	c.ec.ClientTLSInfo.AllowedHostnames = flags.StringsFromFlag(fs, "client-cert-allowed-hostname")
	c.ec.PeerTLSInfo.AllowedCNs = flags.StringsFromFlag(fs, "peer-cert-allowed-cn")
	c.ec.PeerTLSInfo.AllowedHostnames = flags.StringsFromFlag(fs, "peer-cert-allowed-hostname")
	c.ec.CipherSuites = flags.StringsFromFlag(fs, "cipher-suites")
	c.ec.MaxConcurrentStreams = flags.Uint32FromFlag(fs, "max-concurrent-streams")
	c.ec.LogOutputs = flags.UniqueStringsFromFlag(fs, "log-outputs")
	c.ec.ClusterState = c.clusterState.String()
	// etcd drops its default advertise-client-urls when
	// listen-client-urls is set and it is not, and its default
	// initial-cluster when discovery is set and it is not.
	if flags.IsSet(fs, "listen-client-urls") && !flags.IsSet(fs, "advertise-client-urls") {
		c.ec.AdvertiseClientUrls = nil
	}
	if (c.ec.DNSCluster != "" || c.ec.DNSClusterServiceName != "" || len(c.ec.DiscoveryCfg.Endpoints) > 0) && !flags.IsSet(fs, "initial-cluster") {
		c.ec.InitialCluster = ""
	}
	fs.Visit(func(f *flag.Flag) { c.ec.FlagsExplicitlySet[f.Name] = true })
	if c.fallback.String() == "proxy" {
		return errors.New(`v2 proxy is deprecated, and --discovery-fallback can't be configured as "proxy"`)
	}
	return c.ec.Validate()
}

// fromFile is etcd's configFromFile, plus tigerstore's keys of the file.
func (c *config) fromFile(path string) error {
	ec, err := embed.ConfigFromFile(path)
	if err != nil {
		return err
	}
	c.ec = *ec
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var keys map[string]any
	if err := yaml.Unmarshal(b, &keys); err != nil {
		return err
	}
	for _, k := range retiredKeys {
		if _, ok := keys[k]; ok {
			return fmt.Errorf("%w: %s", errRetiredKey, k)
		}
	}
	// The file replaces the command line, tigerstore's flags too.
	c.own = ownFlags{}
	return yaml.Unmarshal(b, &c.own)
}

// version is tigerstore's release version. The release workflow sets it
// with -ldflags "-X main.version=v0.1.0"; /version keeps etcd's string,
// which kubeadm reads.
var version = "dev"

// gitSHA is the commit the binary was built from, as etcd's version
// shows it.
func gitSHA() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				return s.Value[:min(len(s.Value), 7)]
			}
		}
	}
	return "Not provided (use ./build instead of go build)"
}
