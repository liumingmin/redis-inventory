package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

const (
	partitions   = 64
	maxRecords   = 256000
	overflowName = "[其余前缀 · 见明细]"
)

// Only the digest, three label IDs, primary index and TTL bucket go to disk.
type record [32 + 3*4 + 2 + 1]byte

type shard struct {
	file *os.File
	buf  *bufio.Writer
}

type partitionSet struct {
	dir   string
	files [partitions]shard
}

func (p *partitionSet) write(r *record, depth int) error {
	buf, err := p.writer(r[depth])
	if err != nil {
		return err
	}
	_, err = buf.Write(r[:])
	return err
}

func (p *partitionSet) writer(hash byte) (*bufio.Writer, error) {
	s := &p.files[hash%partitions]
	if s.file == nil {
		f, err := os.CreateTemp(p.dir, "part-")
		if err != nil {
			return nil, err
		}
		s.file = f
		s.buf = bufio.NewWriterSize(f, 64*1024)
	}
	return s.buf, nil
}

func (p *partitionSet) close() error {
	var result error
	for i := range p.files {
		s := &p.files[i]
		if s.buf == nil {
			continue
		}
		if err := s.buf.Flush(); err != nil {
			result = err
		}
		if err := s.file.Close(); err != nil {
			result = err
		}
		s.buf = nil
	}
	return result
}

// Split oversized partitions again using the next hash byte. Duplicate-heavy
// partitions need at most one entry per distinct digest in the in-memory set.
func (p *partitionSet) reduce(ctx context.Context, depth, limit int, consume func(*record) error) error {
	for _, s := range p.files {
		if s.file == nil {
			continue
		}
		path := s.file.Name()
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		count := info.Size() / int64(len(record{}))
		child := partitionSet{dir: p.dir}
		split := count > int64(limit) && depth < sha256.Size
		size := int(count)
		if split || size > limit {
			size = 0
		}
		seen := make(map[[sha256.Size]byte]struct{}, size)
		err = readRecords(ctx, path, func(r *record) error {
			if split {
				return child.write(r, depth)
			}
			var hash [sha256.Size]byte
			copy(hash[:], r[:32])
			if _, exists := seen[hash]; exists {
				return nil
			}
			seen[hash] = struct{}{}
			return consume(r)
		})
		closeErr := child.close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if err = os.Remove(path); err != nil {
			return err
		}
		if split {
			if err = child.reduce(ctx, depth+1, limit, consume); err != nil {
				return err
			}
		}
	}
	return nil
}

func readRecords(ctx context.Context, path string, fn func(*record) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	b := bufio.NewReaderSize(f, 128*1024)
	var r record
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		_, err = io.ReadFull(b, r[:])
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err = fn(&r); err != nil {
			return err
		}
	}
}

type labels struct {
	ids    map[string]uint32
	rows   []*LifecycleStats
	byName map[string]*LifecycleStats
}

func (s *store) intern(level int, name string, bucket int) (uint32, error) {
	l := &s.levels[level]
	if id, ok := l.ids[name]; ok {
		return id, nil
	}
	if len(l.rows) >= s.limit {
		return s.extra.append(level, name, bucket)
	}
	id := uint32(len(l.rows))
	row := new(LifecycleStats)
	l.ids[name] = id
	l.byName[name] = row
	l.rows = append(l.rows, row)
	return id, nil
}

type store struct {
	mu     sync.Mutex
	limit  int
	rules  rules
	levels [3]labels
	nodes  []*LifecycleStats
	stats  InventoryStats
	disk   partitionSet
	extra  prefixSpill
}

func newStore(dir string, masters []string, rs rules, limit int) *store {
	s := &store{limit: limit, rules: rs, disk: partitionSet{dir: dir}}
	s.extra.dir = dir
	for i := range s.levels {
		s.levels[i] = labels{ids: make(map[string]uint32), byName: make(map[string]*LifecycleStats)}
	}
	s.stats = InventoryStats{Level1Prefixes: s.levels[0].byName, Level2Prefixes: s.levels[1].byName,
		BizPrefixes: s.levels[2].byName, Nodes: make(map[string]*LifecycleStats)}
	for _, addr := range masters {
		row := new(LifecycleStats)
		s.stats.Nodes[addr] = row
		s.nodes = append(s.nodes, row)
	}
	return s
}

func (s *store) appendBatch(node int, keys [][]byte, ttls []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var r record
	binary.LittleEndian.PutUint16(r[44:46], uint16(node))
	for i, key := range keys {
		b := bucket(ttls[i])
		if b == expired {
			continue
		}
		digest := sha256.Sum256(key)
		copy(r[:], digest[:])
		for j, name := range s.rules.classify(string(key)) {
			id, err := s.intern(j, name, b)
			if err != nil {
				return fmt.Errorf("保存前缀明细: %w", err)
			}
			binary.LittleEndian.PutUint32(r[32+j*4:], id)
		}
		r[46] = byte(b)
		if err := s.disk.write(&r, 0); err != nil {
			return fmt.Errorf("写入临时分区: %w", err)
		}
	}
	return nil
}

func (s *store) aggregate(ctx context.Context) error {
	if err := s.extra.close(); err != nil {
		return err
	}
	if err := s.disk.close(); err != nil {
		return err
	}
	err := s.disk.reduce(ctx, 1, maxRecords, func(r *record) error {
		b, node := int(r[46]), int(binary.LittleEndian.Uint16(r[44:46]))
		if b >= len(intervals) || node >= len(s.nodes) {
			return errors.New("临时分区数据损坏")
		}
		s.stats.Global.add(b)
		s.nodes[node].add(b)
		for i, l := range s.levels {
			id := binary.LittleEndian.Uint32(r[32+i*4:])
			if id&spillFlag != 0 {
				if err := s.extra.keep(id); err != nil {
					return err
				}
				continue
			}
			if int(id) >= len(l.rows) {
				return errors.New("临时分区分类编号异常")
			}
			l.rows[id].add(b)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := s.extra.finish(ctx, &s.levels, s.limit); err != nil {
		return err
	}
	return s.stats.validate()
}
