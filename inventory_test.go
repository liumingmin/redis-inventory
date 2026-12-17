package main

import (
	"context"
	"flag"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liumingmin/redis-inventory/internal/redistest"
)

var (
	bulk    = redistest.Bulk
	array   = redistest.Array
	integer = redistest.Integer
)

func TestClusterInventory(t *testing.T) {
	for _, mode := range []string{"normal", "redirect", "failover", "check", "limited", "denied", "empty", "prefixes"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("REDIS_PASSWORD", t.Name())
			a, b := redistest.Listen(t), redistest.Listen(t)
			primary := func(f *redistest.Server, id string) string {
				return array(bulk("127.0.0.1"), integer(f.Addr().(*net.TCPAddr).Port), bulk(id))
			}
			var discoveries, pttls, memCalls int32
			serve := func(f *redistest.Server) func([]string) string {
				return func(cmd []string) string {
					switch cmd[0] {
					case "AUTH":
						if cmd[1] != t.Name() {
							t.Error("auth mismatch")
						}
						return "+OK\r\n"
					case "CLUSTER":
						if cmd[1] != "SLOTS" {
							t.Error("unexpected CLUSTER command")
						}
						id := "a"
						if atomic.AddInt32(&discoveries, 1) > 1 && mode == "failover" {
							id = "changed"
						}
						return array(array(integer(0), integer(100), primary(a, id), array(bulk("invalid"), integer(7777))),
							array(integer(101), integer(9000), primary(b, "b")), array(integer(9001), integer(16383), primary(a, id)))
					case "DBSIZE":
						if mode == "empty" {
							return integer(0)
						}
						return integer(2)
					case "INFO":
						if cmd[1] != "memory" {
							t.Error("unexpected INFO command")
						}
						atomic.AddInt32(&memCalls, 1)
						if mode == "denied" && f == b {
							return "-NOPERM raw-test-key\r\n"
						}
						return bulk("# Memory\r\nused_memory:10000\r\nmem_fragmentation_ratio:1.25\r\n")
					case "SCAN":
						if mode == "empty" {
							return array(bulk("0"), array())
						}
						if f == a && cmd[1] == "0" && mode != "check" {
							return array(bulk("3"), array())
						}
						if f == a {
							return array(bulk("0"), array(bulk("cache:entry:1234:opaqueSuffix"), bulk("cache:entry:1234:opaqueSuffix"), bulk("gone")))
						}
						return array(bulk("0"), array(bulk("catalog:item:detail:4567:opaqueSuffix")))
					case "PTTL":
						atomic.AddInt32(&pttls, 1)
						if f == a && mode == "normal" && atomic.LoadInt32(&pttls) == 2 {
							return ""
						}
						if cmd[1] == "gone" {
							return integer(-2)
						}
						if f == b {
							if mode == "redirect" {
								return "-MOVED 17 raw-test-key\r\n"
							}
							return integer(100)
						}
						return integer(-1)
					default:
						t.Errorf("disallowed command %q", cmd[0])
						return "-ERR forbidden\r\n"
					}
				}
			}
			a.Start(serve(a))
			b.Start(serve(b))
			var o options
			o.flags(flag.NewFlagSet("inventory", flag.ContinueOnError))
			o.cluster.Addrs = a.Addr().String()
			o.tempDir = t.TempDir()
			o.workers = 2
			o.check = mode == "check"
			o.output = filepath.Join(t.TempDir(), "report.html")
			if mode == "prefixes" {
				o.maxPrefixes = 1
			}
			if mode == "normal" {
				o.workers = 1
			}
			if mode == "limited" {
				o.qps = 10
				o.batchSize = 1
			}
			if err := o.configure(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			started := time.Now()
			r, err := inventory(ctx, &o, nil)
			if err != nil {
				t.Fatal(err)
			}
			if atomic.LoadInt32(&memCalls) != 2 || len(r.Nodes) != 2 {
				t.Fatal("duplicate master or replica scanned")
			}
			if mode == "empty" {
				if r.Stats.Global.Total != 0 || len(r.Stats.Nodes) != 2 || atomic.LoadInt32(&pttls) != 0 || len(r.Warnings) != 0 {
					t.Fatal("unexpected result for empty cluster")
				}
				return
			}
			if o.check {
				if atomic.LoadInt32(&pttls) != 2 || len(r.Warnings) != 0 {
					t.Fatal("bad preflight")
				}
				return
			}
			if mode == "limited" && time.Since(started) < 250*time.Millisecond {
				t.Fatal("limiter not shared")
			}
			if mode == "normal" && r.Nodes[0].Retries+r.Nodes[1].Retries != 1 {
				t.Fatal("dropped pipeline not retried")
			}
			if mode == "redirect" || mode == "failover" || mode == "denied" {
				if len(r.Warnings) == 0 || strings.Contains(strings.Join(r.Warnings, ""), "raw-test-key") {
					t.Fatal("missing or unsafe warnings")
				}
			} else if len(r.Warnings) > 0 {
				t.Fatal(r.Warnings)
			}
			if r.Duplicates != 1 || r.Expired != 1 || r.Stats.Global.Buckets[0] != 1 {
				t.Fatal("failed dedup or expiry count")
			}
			if mode != "redirect" && (r.Stats.Global.Total != 2 || r.Stats.Global.Buckets[1] != 1) {
				t.Fatal("invalid totals")
			}
			if entries, _ := os.ReadDir(o.tempDir); len(entries) > 0 {
				t.Fatal("partitions leaked")
			}
			if err = writeReport(o.output, r); err != nil {
				t.Fatal(err)
			}
			html, err := os.ReadFile(o.output)
			if err != nil {
				t.Fatal(err)
			}
			assertRedacted := func(data []byte) {
				t.Helper()
				for _, value := range []string{t.Name(), "raw-test-key", "opaqueSuffix"} {
					if strings.Contains(string(data), value) {
						t.Fatal("unexpected credential, raw error or key suffix in report")
					}
				}
			}
			assertRedacted(html)
			if mode == "prefixes" {
				if !r.Overflow || r.PrefixFile != "report-prefixes.csv" || r.Omitted != [3]int{1, 1, 1} || r.OmittedBizBuckets[1] != 1 {
					t.Fatal("missing prefix metadata")
				}
				detail, err := os.ReadFile(filepath.Join(filepath.Dir(o.output), r.PrefixFile))
				assertRedacted(detail)
				if err != nil || !strings.Contains(string(detail), "业务前缀,catalog:item:detail,1,0,1,") || strings.Contains(string(detail), "4567") {
					t.Fatal("incorrect or unsafe details", err)
				}
			} else if r.Overflow || r.PrefixFile != "" {
				t.Fatal("unexpected prefix CSV")
			}
		})
	}
}
