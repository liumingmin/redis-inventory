package main

import (
	"bufio"
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/csv"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
)

// A spilled ID identifies one observation, not a distinct name. During key
// deduplication mark just the winning observations (one bit per spilled row).
const spillFlag uint32 = 1 << 31
const prefixPartitionLimit = 64000

var levelNames = [3]string{"一级前缀", "二级前缀", "业务前缀"}

type prefixSpill struct {
	partitionSet
	count        uint32
	kept         []byte
	file         *os.File
	csv          *csv.Writer
	omitted      [3]int
	bucketCounts [len(intervals)]int
}

func (p *prefixSpill) append(level int, name string, b int) (uint32, error) {
	if p.count >= spillFlag {
		return 0, errors.New("前缀临时记录超出可支持范围")
	}
	index := p.count
	p.count++
	if index%8 == 0 {
		p.kept = append(p.kept, 0)
	}
	var h [8]byte
	binary.LittleEndian.PutUint32(h[:], index)
	binary.LittleEndian.PutUint16(h[4:], uint16(len(name)))
	h[6], h[7] = byte(level), byte(b)
	return spillFlag | index, writePrefix(&p.partitionSet, 0, h, name)
}

func (p *prefixSpill) keep(id uint32) error {
	index := id &^ spillFlag
	if index >= p.count {
		return errors.New("无效的前缀临时编号")
	}
	p.kept[index/8] |= 1 << (index % 8)
	return nil
}

func writePrefix(parts *partitionSet, depth int, h [8]byte, name string) error {
	hash := sha256.Sum256([]byte(name))
	w, err := parts.writer(hash[depth])
	if err != nil {
		return err
	}
	if _, err = w.Write(h[:]); err != nil {
		return err
	}
	_, err = w.WriteString(name)
	return err
}

type prefixKey struct {
	level byte
	name  string
}

func (p *prefixSpill) read(ctx context.Context, path string, fn func([8]byte, string) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, 128*1024)
	var h [8]byte
	var buf [1024]byte
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		if _, err = io.ReadFull(reader, h[:]); err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		i, n := binary.LittleEndian.Uint32(h[:]), int(binary.LittleEndian.Uint16(h[4:]))
		if i >= p.count || n == 0 || n > len(buf) || int(h[6]) >= len(levelNames) || int(h[7]) >= len(intervals) {
			return errors.New("前缀分区数据损坏")
		}
		if _, err = io.ReadFull(reader, buf[:n]); err != nil {
			return err
		}
		if p.kept[i/8]&(1<<(i%8)) != 0 {
			if err = fn(h, string(buf[:n])); err != nil {
				return err
			}
		}
	}
}

// Split by distinct label count, so a single heavily used prefix stays cheap.
func (p *prefixSpill) reducePrefixes(ctx context.Context, parts *partitionSet, depth int, emit func(prefixKey, *LifecycleStats) error) error {
	for _, sh := range parts.files {
		if sh.file == nil {
			continue
		}
		path := sh.file.Name()
		rows := make(map[prefixKey]*LifecycleStats)
		full := errors.New("前缀分区需要拆分")
		err := p.read(ctx, path, func(h [8]byte, name string) error {
			key := prefixKey{h[6], name}
			row := rows[key]
			if row == nil {
				if len(rows) >= prefixPartitionLimit {
					return full
				}
				row = new(LifecycleStats)
				rows[key] = row
			}
			row.add(int(h[7]))
			return nil
		})
		if err == full && depth < sha256.Size {
			rows = nil
			child := partitionSet{dir: p.dir}
			err = p.read(ctx, path, func(h [8]byte, name string) error { return writePrefix(&child, depth, h, name) })
			closeErr := child.close()
			if err != nil {
				return err
			}
			if closeErr != nil {
				return closeErr
			}
			if err = p.reducePrefixes(ctx, &child, depth+1, emit); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		for key, row := range rows {
			if err = emit(key, row); err != nil {
				return err
			}
		}
		if err = os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

type namedStats struct {
	name  string
	stats *LifecycleStats
}

// Least useful visible prefix at the root. Ties are resolved by name so the
// selected rows do not depend on SCAN order or which worker finishes first.
type prefixHeap []namedStats

func (h prefixHeap) Len() int { return len(h) }
func (h prefixHeap) Less(i, j int) bool {
	if h[i].stats.Total == h[j].stats.Total {
		return h[i].name > h[j].name
	}
	return h[i].stats.Total < h[j].stats.Total
}
func (h prefixHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *prefixHeap) Push(v interface{}) { *h = append(*h, v.(namedStats)) }
func (h *prefixHeap) Pop() interface{}   { a := *h; v := a[len(a)-1]; *h = a[:len(a)-1]; return v }

func (p *prefixSpill) finish(ctx context.Context, levels *[3]labels, limit int) (result error) {
	if p.count == 0 {
		return nil
	}
	f, err := os.CreateTemp(p.dir, "prefixes-*.csv")
	if err != nil {
		return err
	}
	p.file = f
	defer func() {
		if err := f.Close(); result == nil {
			result = err
		}
	}()
	if _, err = f.WriteString("\ufeff"); err != nil {
		return err
	}
	p.csv = csv.NewWriter(f)
	header := []string{"层级", "前缀", "Key 总数"}
	for _, v := range intervals {
		header = append(header, v.Label)
	}
	if err = p.csv.Write(header); err != nil {
		return err
	}
	var tops [3]prefixHeap
	for i, l := range levels {
		for name, row := range l.byName {
			tops[i] = append(tops[i], namedStats{name, row})
		}
		heap.Init(&tops[i])
	}
	err = p.reducePrefixes(ctx, &p.partitionSet, 1, func(k prefixKey, row *LifecycleStats) error {
		group := levels[k.level].byName
		top := &tops[k.level]
		heap.Push(top, namedStats{k.name, row})
		group[k.name] = row
		if top.Len() <= limit {
			return nil
		}
		tail := heap.Pop(top).(namedStats)
		delete(group, tail.name)
		if group[overflowName] == nil {
			group[overflowName] = new(LifecycleStats)
		}
		sum := group[overflowName]
		sum.Total += tail.stats.Total
		for j, v := range tail.stats.Buckets {
			sum.Buckets[j] += v
			if k.level == 2 && v > 0 {
				p.bucketCounts[j]++
			}
		}
		p.omitted[k.level]++
		return p.writeRow(int(k.level), tail)
	})
	if err != nil {
		return err
	}
	p.csv.Flush()
	if err = p.csv.Error(); err != nil {
		return err
	}
	return nil
}

// The sidecar holds only the omitted rows, never Redis keys or values.
func (p *prefixSpill) writeRow(level int, v namedStats) error {
	name := v.name
	trimmed := strings.TrimSpace(name)
	if (len(trimmed) > 0 && strings.ContainsAny(trimmed[:1], "=+-@")) || strings.ContainsAny(name[:1], "\t\r\n") {
		name = "'" + name
	}
	fields := []string{levelNames[level], name, strconv.FormatInt(v.stats.Total, 10)}
	for _, n := range v.stats.Buckets {
		fields = append(fields, strconv.FormatInt(n, 10))
	}
	return p.csv.Write(fields)
}
