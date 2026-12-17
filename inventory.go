package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/liumingmin/redis-inventory/internal/rediscluster"
)

type nodeInfo struct {
	Addr             string
	DBSize           int64
	Memory           map[string]float64
	Status           string
	Errors, Retries  int
	Scanned, Expired int64
	Duration         string
}

type report struct {
	Intervals           []interval
	Started, Duration   string
	Stats               InventoryStats
	Nodes               []nodeInfo
	Expired, Duplicates int64
	Warnings            []string
	Overflow            bool
	PrefixFile          string `json:",omitempty"`
	Omitted             [3]int
	OmittedBizBuckets   [len(intervals)]int
}

func (r *report) warn(s string) {
	log.Print(s)
	r.Warnings = append(r.Warnings, s)
}

func inspect(ctx context.Context, o *options, addr string) nodeInfo {
	c := rediscluster.NewClient(addr, &o.cluster)
	defer c.Close()
	n := nodeInfo{Addr: addr, Status: "就绪", DBSize: -1}
	size, err := c.DBSize(ctx)
	if err == nil {
		n.DBSize = size
	} else {
		n.Errors++
		n.Status = "DBSIZE 读取失败"
	}
	info, err := c.Memory(ctx)
	n.Memory = parseMemory(info)
	if _, ok := n.Memory["used_memory"]; err != nil || !ok {
		n.Errors++
		n.Status = "INFO memory 读取失败"
	}
	if o.check {
		_, keys, err := c.Scan(ctx, 0, 10)
		if err == nil && len(keys) > 0 {
			_, err = c.PTTLs(ctx, keys[:1], rate.NewLimiter(1, 1))
		} else if err == nil {
			log.Printf("%s 首批无 Key，未验证 PTTL 权限", addr)
		}
		if err != nil {
			n.Errors++
			n.Status = err.Error()
		}
	}
	n.Retries = c.Retries
	return n
}

func scanNode(ctx context.Context, o *options, n *nodeInfo, node int, s *store, limiter *rate.Limiter, progress *int64) error {
	c := rediscluster.NewClient(n.Addr, &o.cluster)
	start := time.Now()
	defer func() {
		c.Close()
		n.Retries += c.Retries
		n.Duration = time.Since(start).Round(time.Millisecond).String()
	}()
	var cursor uint64
	for {
		next, keys, err := c.Scan(ctx, cursor, o.scanCount)
		if err != nil {
			return err
		}
		for len(keys) > 0 {
			count := o.batchSize
			if count > len(keys) {
				count = len(keys)
			}
			batch := keys[:count]
			ttls, err := c.PTTLs(ctx, batch, limiter)
			if err != nil {
				return err
			}
			if err = s.appendBatch(node, batch, ttls); err != nil {
				return err
			}
			for _, ttl := range ttls {
				if ttl == -2 {
					n.Expired++
				}
			}
			n.Scanned += int64(count)
			atomic.AddInt64(progress, int64(count))
			keys = keys[count:]
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}

func scanAll(ctx context.Context, o *options, r *report, s *store, expected int64) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var processed int64
	if o.progress > 0 {
		go func() {
			ticker := time.NewTicker(o.progress)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					log.Printf("已检查 %d 个 Key，初始 DBSIZE 合计约 %d", atomic.LoadInt64(&processed), expected)
				}
			}
		}()
	}
	limiter := rate.NewLimiter(rate.Limit(o.qps), o.batchSize)
	jobs := make(chan int, len(r.Nodes))
	for i := range r.Nodes {
		jobs <- i
	}
	close(jobs)
	var wg sync.WaitGroup
	var fatalErr error
	var once sync.Once
	for w := 0; w < o.workers && w < len(r.Nodes); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if ctx.Err() != nil {
					return
				}
				n := &r.Nodes[i]
				err := scanNode(ctx, o, n, i, s, limiter, &processed)
				if err != nil {
					var diskErr *os.PathError
					if errors.As(err, &diskErr) {
						once.Do(func() { fatalErr = err; cancel() })
						return
					}
					n.Status = err.Error()
					n.Errors++
				} else if n.Errors == 0 {
					n.Status = "完成"
				}
				log.Printf("%s %s，已检查 %d，失效 %d，重试 %d", n.Addr, n.Status, n.Scanned, n.Expired, n.Retries)
			}
		}()
	}
	wg.Wait()
	if fatalErr != nil {
		return fatalErr
	}
	return ctx.Err()
}

func inventory(ctx context.Context, o *options, rs rules) (*report, error) {
	start := time.Now()
	initial, err := rediscluster.Discover(ctx, &o.cluster)
	if err != nil {
		return nil, err
	}
	r := &report{Started: start.Format("2006-01-02 15:04:05 -0700"), Intervals: intervals[:]}
	var expected int64
	for _, addr := range initial.Masters {
		n := inspect(ctx, o, addr)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if n.DBSize >= 0 {
			expected += n.DBSize
		}
		if o.check && n.Errors > 0 {
			r.warn(fmt.Sprintf("%s 预检异常，%s", addr, n.Status))
		}
		r.Nodes = append(r.Nodes, n)
		log.Printf("主节点 %s，DBSIZE %d", addr, n.DBSize)
	}
	if o.check {
		return r, nil
	}
	dir, err := os.MkdirTemp(o.tempDir, "redis-inventory-")
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("清理临时目录失败: %v", err)
		}
	}()
	s := newStore(dir, initial.Masters, rs, o.maxPrefixes)
	defer s.disk.close()
	defer s.extra.close()
	if err = scanAll(ctx, o, r, s, expected); err != nil {
		return nil, err
	}
	final, err := rediscluster.Discover(ctx, &o.cluster)
	if err != nil || final.Owners != initial.Owners {
		r.warn("扫描前后的集群槽位或主节点发生变化，或拓扑复核失败")
	}
	log.Print("正在进行分区去重和统计校验")
	if err = s.aggregate(ctx); err != nil {
		return nil, err
	}
	r.Stats = s.stats
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if s.extra.file != nil {
		path := strings.TrimSuffix(o.output, filepath.Ext(o.output)) + "-prefixes.csv"
		if err = publishPrefixes(path, s.extra.file.Name()); err != nil {
			return nil, fmt.Errorf("无法发布前缀明细: %w", err)
		}
		r.Overflow = true
		r.PrefixFile = filepath.Base(path)
		r.Omitted = s.extra.omitted
		r.OmittedBizBuckets = s.extra.bucketCounts
		log.Printf("其余前缀已逐项保存到 %s（一级 %d，二级 %d，业务 %d）", path, r.Omitted[0], r.Omitted[1], r.Omitted[2])
	}
	var scanned int64
	for _, n := range r.Nodes {
		if n.Errors > 0 {
			r.warn(n.Addr + " 节点数据不完整，" + n.Status)
		}
		r.Expired += n.Expired
		scanned += n.Scanned
	}
	r.Duplicates = scanned - r.Expired - r.Stats.Global.Total
	r.Duration = time.Since(start).Round(time.Millisecond).String()
	return r, ctx.Err()
}
