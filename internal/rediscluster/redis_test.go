package rediscluster

import (
	"flag"
	"os"
	"path/filepath"
	"testing"
)

func TestProxyIPs(t *testing.T) {
	o := Config{}
	o.Flags(flag.NewFlagSet("test", flag.ContinueOnError))
	o.Path = filepath.Join(t.TempDir(), "redis.yml")
	data := []byte(`ext:
  redisc:
    proxyips: {"127.0.0.2": "127.0.0.4"}
    dbs:
      - key: redisc_db
        host: ["127.0.0.1:7000"]
        proxyips: {"127.0.0.2": "127.0.0.1"}
      - key: inherited
        host: ["127.0.0.4:7000"]
`)
	if err := os.WriteFile(o.Path, data, 0600); err != nil {
		t.Fatal(err)
	}
	for key, host := range map[string]string{"redisc_db": "127.0.0.1", "inherited": "127.0.0.4"} {
		o.DBKey = key
		if err := o.Configure(); err != nil {
			t.Fatal(err)
		}
		top := Topology{Masters: []string{"127.0.0.2:7000", "127.0.0.2:7001", "127.0.0.3:7000"}}
		top.Owners[0] = "127.0.0.2:7000|primaryID"
		if err := top.mapMasters(o.ProxyIPs); err != nil {
			t.Fatal(err)
		}
		if top.Masters[0] != host+":7000" || top.Masters[1] != host+":7001" || top.Masters[2] != "127.0.0.3:7000" ||
			top.Owners[0] != "127.0.0.2:7000|primaryID" {
			t.Fatalf("incorrect mapping for %s: %v", key, top.Masters)
		}
	}
	top := Topology{Masters: []string{"127.0.0.2:7000", "127.0.0.3:7000"}}
	if err := top.mapMasters(map[string]string{"127.0.0.2": "127.0.0.3"}); err == nil {
		t.Fatal("ambiguous primary mapping accepted")
	}
}

func TestIncompleteSlots(t *testing.T) {
	master := []interface{}{[]byte("127.0.0.1"), int64(6379)}
	part := []interface{}{int64(0), int64(10), master}
	for _, slots := range [][]interface{}{{part}, {part, part}} {
		if _, err := parseSlots("127.0.0.1:6379", slots); err == nil {
			t.Fatal("expected slot gap/overlap error")
		}
	}
}
