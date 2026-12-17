package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestAllBoundaries(t *testing.T) {
	if len(intervals) != 17 || bucket(-1) != 0 || bucket(-2) != expired || bucket(0) != 1 {
		t.Fatal("invalid special lifetime")
	}
	upper := []int64{300000, 3600000, 21600000, 86400000, 3 * day, 7 * day, 30 * day, 60 * day, 90 * day, 180 * day, 365 * day, 730 * day, 1095 * day, 1825 * day, 3650 * day}
	for i, v := range upper {
		if bucket(v-1) != i+1 || bucket(v) != i+1 || bucket(v+1) != i+2 {
			t.Errorf("boundary %d ms", v)
		}
	}
}

func TestRulesAndFallback(t *testing.T) {
	rs, err := readRules("redis-rules.example.yml")
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][3]string{
		"catalog:item:detail:12345":                     {"catalog", "catalog:item", "catalog:item:detail"},
		"catalog:group:detail:67890":                    {"catalog", "catalog:group", "catalog:group:detail"},
		"cache:entry:12345":                             {"cache", "cache:entry", "cache:entry"},
		"cart:line:123:456":                             {"cart", "cart:line", "cart:line"},
		"svc:page:0123456789abcdef01234567":             {"svc", "svc:page", "svc:page"},
		"svc:item:00000000-0000-4000-8000-000000000000": {"svc", "svc:item", "svc:item"},
		"svc:item:1700000000":                           {"svc", "svc:item", "svc:item"},
		"cache:123:slot:opaqueID":                       {"cache", "cache:*", "cache:*:slot"},
		"unknown":                                       {"[无前缀]", "[无前缀]", "[无前缀]"},
		"abc:\xff":                                      {"[特殊键]", "[特殊键]", "[特殊键]"},
	}
	for key, want := range cases {
		for _, matcher := range []rules{rs, nil} {
			if got := matcher.classify(key); got != want {
				t.Errorf("classify(%q)=%v want %v", key, got, want)
			}
		}
	}
	for key, want := range map[string][3]string{
		"cart:line:first:second":           {"cart", "cart:line", "cart:line"},
		"tenant:example:items":             {"tenant", "tenant:*", "tenant:*:items"},
		"cache:region:west:entry:opaqueID": {"cache", "cache:region", "cache:region:*:entry"},
	} {
		if got := rs.classify(key); got != want {
			t.Errorf("classify(%q)=%v want %v", key, got, want)
		}
	}
}

func TestExampleHasNoTarget(t *testing.T) {
	var o options
	o.flags(flag.NewFlagSet("example", flag.ContinueOnError))
	o.cluster.Path = "conf.example.yml"
	if err := o.configure(); err == nil || len(o.cluster.Seeds) != 0 {
		t.Fatal("example must require explicit cluster configuration")
	}
}

func TestConfig(t *testing.T) {
	o := options{}
	o.flags(flag.NewFlagSet("test", flag.ContinueOnError))
	o.cluster.Path = filepath.Join(t.TempDir(), "conf.yml")
	data := []byte("ext:\n  redisc:\n    host: ''\n    dbs:\n      - key: redisc_db\n        host: ['localhost:7000','localhost:7001']\n        password: \"\"\n")
	if err := os.WriteFile(o.cluster.Path, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REDIS_PASSWORD", t.Name())
	if err := o.configure(); err != nil {
		t.Fatal(err)
	}
	if len(o.cluster.Seeds) != 2 || o.cluster.Password != t.Name() || o.qps != 1000 || o.batchSize != 200 || o.workers != 1 {
		t.Fatal("unexpected defaults")
	}
	o.qps = 2
	if err := o.configure(); err != nil || o.batchSize != 2 {
		t.Fatal("batch size must fit limiter")
	}
}

func TestDedupAndReport(t *testing.T) {
	dir := t.TempDir()
	s := newStore(dir, []string{"n1", "n2"}, nil, 1)
	defer s.disk.close()
	if err := s.appendBatch(0, [][]byte{[]byte("abc:id:123"), []byte("abc:id:123"), []byte("gone")}, []int64{0, -1, -2}); err != nil {
		t.Fatal(err)
	}
	if err := s.appendBatch(1, [][]byte{[]byte("other:name:123"), []byte("abc:id:123")}, []int64{-1, 10 * day}); err != nil {
		t.Fatal(err)
	}
	if err := s.aggregate(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.stats.Global.Total != 2 || s.stats.Nodes["n1"].Buckets[1] != 1 || s.stats.BizPrefixes[overflowName].Buckets[0] != 1 {
		t.Fatal(s.stats)
	}
	if files, _ := os.ReadDir(dir); len(files) != 1 || filepath.Ext(files[0].Name()) != ".csv" {
		t.Fatal("only prefix detail CSV should remain until publication")
	}
	if s.extra.omitted != [3]int{1, 1, 1} {
		t.Fatal(s.extra.omitted)
	}
	r := &report{Stats: s.stats, Intervals: intervals[:], Warnings: []string{"</script><img src=x>"}}
	file := filepath.Join(dir, "report.html")
	if err := writeReport(file, r); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"abc:id:123", "</script><img", "<!--INVENTORY_DATA-->", "https://", "http://"} {
		if bytes.Contains(data, []byte(forbidden)) {
			t.Errorf("unexpected %q", forbidden)
		}
	}
	_, body, _ := bytes.Cut(data, []byte("id=\"inventory\">"))
	payload, _, _ := bytes.Cut(body, []byte("</script>"))
	var decoded report
	if err = json.Unmarshal(payload, &decoded); err != nil || len(decoded.Intervals) != 17 || decoded.Stats.Global != r.Stats.Global {
		t.Fatalf("report payload: %v", err)
	}
}

func TestLateLargePrefixAndSpilledDuplicates(t *testing.T) {
	dir := t.TempDir()
	s := newStore(dir, []string{"n1", "n2"}, nil, 10000)
	defer s.disk.close()
	defer s.extra.close()
	for i := 0; i < 10004; i++ {
		key := []byte("app:entity:kind" + strconv.Itoa(i) + ":123")
		if err := s.appendBatch(0, [][]byte{key}, []int64{day}); err != nil {
			t.Fatal(err)
		}
	}
	// A frequent prefix first seen after the display limit must still be visible.
	for i := 0; i < 30; i++ {
		key := []byte("app:entity:late:" + strconv.Itoa(i))
		if err := s.appendBatch(0, [][]byte{key}, []int64{-1}); err != nil {
			t.Fatal(err)
		}
		if err := s.appendBatch(1, [][]byte{key}, []int64{hour}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.aggregate(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.stats.Global.Total != 10034 || len(s.stats.BizPrefixes) != 10001 ||
		s.stats.BizPrefixes["app:entity:late"].Buckets[0] != 30 || s.stats.Nodes["n2"].Total != 0 ||
		s.extra.omitted != [3]int{0, 0, 5} || s.extra.bucketCounts[4] != 5 {
		t.Fatal("incorrect top prefixes after deduplication")
	}
	path := filepath.Join(t.TempDir(), "report-prefixes.csv")
	if err := publishPrefixes(path, s.extra.file.Name()); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(b, []byte("\ufeff")))).ReadAll()
	if err != nil || len(rows) != 6 || len(rows[0]) != 20 {
		t.Fatalf("invalid csv: %v", err)
	}
	found := map[string]bool{}
	for _, row := range rows[1:] {
		if row[0] != "业务前缀" || row[2] != "1" || row[7] != "1" || found[row[1]] || s.stats.BizPrefixes[row[1]] != nil {
			t.Fatal("unexpected detail row", row)
		}
		found[row[1]] = true
	}
	if len(found) != 5 || s.stats.BizPrefixes[overflowName].Buckets[4] != 5 {
		t.Fatal("inconsistent summary")
	}
}

func TestSplitPartition(t *testing.T) {
	p := partitionSet{dir: t.TempDir()}
	for _, id := range []byte{1, 1, 2, 3, 4} {
		r := record{0, id}
		if err := p.write(&r, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.close(); err != nil {
		t.Fatal(err)
	}
	n := 0
	if err := p.reduce(context.Background(), 1, 2, func(*record) error { n++; return nil }); err != nil || n != 4 {
		t.Fatal(n, err)
	}
}

// Run explicitly with -bench TenMillion -benchtime=1x. No Redis is needed.
func BenchmarkTenMillion(b *testing.B) {
	const count = 10000000
	for step := 0; step < b.N; step++ {
		s := newStore(b.TempDir(), []string{"n1", "n2"}, nil, 10000)
		b.Cleanup(func() { s.disk.close() })
		keys := make([][]byte, 200)
		ttls := make([]int64, len(keys))
		for i := range keys {
			keys[i] = make([]byte, 0, 64)
			ttls[i] = intervals[i%16].UpperMS
			if i%17 == 16 {
				ttls[i] = 3651 * day
			}
		}
		for start := 0; start < count; start += len(keys) {
			for i := range keys {
				keys[i] = strconv.AppendInt(append(keys[i][:0], "catalog:item:detail:"...), int64(start+i), 10)
			}
			if err := s.appendBatch((start/len(keys))%2, keys, ttls); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.aggregate(context.Background()); err != nil {
			b.Fatal(err)
		}
		if s.stats.Global.Total != count {
			b.Fatalf("got %d", s.stats.Global.Total)
		}
	}
}
