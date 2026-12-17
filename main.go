// Command redis-inventory reports Redis Cluster key prefixes and remaining lifetimes.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/liumingmin/redis-inventory/internal/rediscluster"
)

type options struct {
	cluster                                         rediscluster.Config
	rulesPath, output, tempDir                      string
	scanCount, batchSize, qps, workers, maxPrefixes int
	progress                                        time.Duration
	check                                           bool
}

func (o *options) flags(f *flag.FlagSet) {
	o.cluster.Flags(f)

	f.StringVar(&o.rulesPath, "rules", "", "分类规则 YAML，默认自动识别")
	f.StringVar(&o.output, "output", "redis-report.html", "离线 HTML 报告路径")
	f.StringVar(&o.tempDir, "temp-dir", "", "去重分区父目录，默认系统临时目录")
	f.IntVar(&o.scanCount, "scan-count", 500, "SCAN COUNT 提示值")
	f.IntVar(&o.batchSize, "batch-size", 200, "每批 PTTL 上限")
	f.IntVar(&o.qps, "qps", 1000, "所有主节点合计每秒 PTTL 数")
	f.IntVar(&o.workers, "workers", 1, "同时扫描的主节点数")
	f.IntVar(&o.maxPrefixes, "max-prefixes", 10000, "HTML 每级按 Key 数量保留的前缀数，其他前缀逐项写入配套 CSV")
	f.DurationVar(&o.progress, "progress", 10*time.Second, "进度日志间隔，0 关闭")
	f.BoolVar(&o.check, "check", false, "只检查拓扑、节点信息和小批 SCAN/PTTL，不生成报告")
}

func (o *options) configure() error {
	if o.scanCount < 1 || o.batchSize < 1 || o.qps < 1 || o.workers < 1 || o.maxPrefixes < 1 || o.progress < 0 {
		return errors.New("数量必须为正数，日志间隔不能为负")
	}
	if o.batchSize > o.qps {
		o.batchSize = o.qps
	}
	if uint64(o.maxPrefixes) >= uint64(spillFlag) {
		return errors.New("max-prefixes 超出可支持范围")
	}
	if !o.check && !strings.EqualFold(filepath.Ext(o.output), ".html") {
		return errors.New("报告路径必须以 .html 结尾")
	}
	return o.cluster.Configure()
}

func run(ctx context.Context, o *options) error {
	if err := o.configure(); err != nil {
		return err
	}
	rs, err := readRules(o.rulesPath)
	if err != nil {
		return err
	}
	r, err := inventory(ctx, o, rs)
	if err != nil {
		return err
	}
	if !o.check {
		if err = writeReport(o.output, r); err != nil {
			return err
		}
		log.Printf("报告 %s，去重后有效 Key %d，重复 %d，扫描时失效 %d", o.output, r.Stats.Global.Total, r.Duplicates, r.Expired)
	}
	if len(r.Warnings) > 0 {
		return errors.New("盘点不完整，请检查上述告警后重试")
	}
	if o.check {
		log.Print("集群预检通过")
	}
	return nil
}

func main() {
	var o options
	o.flags(flag.CommandLine)
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("不支持位置参数，使用 -help 查看用法")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, &o); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
