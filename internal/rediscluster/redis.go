package rediscluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gomodule/redigo/redis"
	"golang.org/x/time/rate"
)

type Client struct {
	addr    string
	opts    *Config
	conn    redis.Conn
	Retries int
}

func NewClient(addr string, opts *Config) *Client {
	return &Client{addr: addr, opts: opts}
}

func (c *Client) Close() {
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

func (c *Client) connect() error {
	t := c.opts.Timeout
	conn, err := redis.Dial("tcp", c.addr, redis.DialConnectTimeout(t), redis.DialReadTimeout(t), redis.DialWriteTimeout(t))
	if err != nil {
		return err
	}
	if c.opts.Username != "" {
		_, err = conn.Do("AUTH", c.opts.Username, c.opts.Password)
	} else if c.opts.Password != "" {
		_, err = conn.Do("AUTH", c.opts.Password)
	}
	if err != nil {
		conn.Close()
		return err
	}
	c.conn = conn
	return nil
}

// On transport failure discard the connection and replay only the uncommitted
// read. Never copy Redis reply text (it can include a key) to logs or HTML.
func (c *Client) attempt(ctx context.Context, op string, fn func(redis.Conn) error) error {
	for n := 0; ; n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		if c.conn == nil {
			err = c.connect()
		}
		if err == nil {
			err = fn(c.conn)
		}
		if err == nil {
			return nil
		}
		c.Close()
		var re redis.Error
		if errors.As(err, &re) {
			code := strings.SplitN(string(re), " ", 2)[0]
			switch code {
			case "NOPERM", "NOAUTH", "WRONGPASS", "MOVED", "ASK", "CLUSTERDOWN", "READONLY", "LOADING", "ERR":
				return fmt.Errorf("%s 返回 %s", op, code)
			}
			return fmt.Errorf("%s 被 Redis 拒绝", op)
		}
		if n >= c.opts.Retries {
			return fmt.Errorf("%s 连接或响应异常", op)
		}
		c.Retries++
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(n+1) * 150 * time.Millisecond):
		}
	}
}

func (c *Client) read(ctx context.Context, cmd string, args ...interface{}) (reply interface{}, err error) {
	err = c.attempt(ctx, cmd, func(conn redis.Conn) error {
		var e error
		reply, e = conn.Do(cmd, args...)
		return e
	})
	return
}

func (c *Client) DBSize(ctx context.Context) (int64, error) {
	return redis.Int64(c.read(ctx, "DBSIZE"))
}

func (c *Client) Memory(ctx context.Context) (string, error) {
	return redis.String(c.read(ctx, "INFO", "memory"))
}

const slotCount = 16384

type Topology struct {
	Owners  [slotCount]string
	Masters []string
}

func parseSlots(seed string, slots []interface{}) (*Topology, error) {
	t := new(Topology)
	seen := make(map[string]bool)
	invalid := errors.New("CLUSTER SLOTS 返回了无效槽位或主节点地址")
	for _, item := range slots {
		row, err := redis.Values(item, nil)
		if err != nil || len(row) < 3 {
			return nil, invalid
		}
		start, e1 := redis.Int(row[0], nil)
		end, e2 := redis.Int(row[1], nil)
		master, e3 := redis.Values(row[2], nil)
		if e1 != nil || e2 != nil || e3 != nil || start < 0 || end >= slotCount || end < start || len(master) < 2 {
			return nil, invalid
		}
		host, e1 := redis.String(master[0], nil)
		port, e2 := redis.Int(master[1], nil)
		if (e1 != nil && master[0] != nil) || host == "?" || e2 != nil || port < 1 || port > 65535 {
			return nil, invalid
		}
		if host == "" {
			host, _, _ = net.SplitHostPort(seed)
		}
		addr := net.JoinHostPort(host, strconv.Itoa(port))
		id := addr
		if len(master) > 2 {
			if nodeID, err := redis.String(master[2], nil); err == nil {
				id += "|" + nodeID
			}
		}
		if !seen[addr] {
			seen[addr] = true
			t.Masters = append(t.Masters, addr)
		}
		for i := start; i <= end; i++ {
			if t.Owners[i] != "" {
				return nil, errors.New("集群槽位重叠")
			}
			t.Owners[i] = id
		}
	}
	for _, owner := range t.Owners {
		if owner == "" {
			return nil, errors.New("集群未完整覆盖 16384 个槽位")
		}
	}
	sort.Strings(t.Masters)
	return t, nil
}

// Translate advertised addresses only for dialing. Keep the original slot
// owners and node IDs for the final topology comparison.
func (t *Topology) mapMasters(proxyIPs map[string]string) error {
	if len(proxyIPs) == 0 {
		return nil
	}
	seen := make(map[string]bool)
	for i, addr := range t.Masters {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return err
		}
		if mapped := proxyIPs[host]; mapped != "" {
			if net.ParseIP(mapped) == nil {
				return errors.New("proxyips 目标必须是无端口的 IP 地址")
			}
			addr = net.JoinHostPort(mapped, port)
		}
		if seen[addr] {
			return errors.New("proxyips 将多个主节点映射到了同一地址")
		}
		seen[addr] = true
		t.Masters[i] = addr
	}
	return nil
}

func Discover(ctx context.Context, o *Config) (*Topology, error) {
	var last error
	for _, addr := range o.Seeds {
		c := NewClient(addr, o)
		rows, err := redis.Values(c.read(ctx, "CLUSTER", "SLOTS"))
		c.Close()
		if err == nil {
			var t *Topology
			t, err = parseSlots(addr, rows)
			if err == nil {
				if err := t.mapMasters(o.ProxyIPs); err != nil {
					return nil, err
				}
				return t, nil
			}
		}
		last = err
	}
	return nil, fmt.Errorf("无法发现主节点: %w", last)
}

func (c *Client) Scan(ctx context.Context, cursor uint64, count int) (uint64, [][]byte, error) {
	row, err := redis.Values(c.read(ctx, "SCAN", strconv.FormatUint(cursor, 10), "COUNT", count))
	if err != nil {
		return 0, nil, err
	}
	if len(row) != 2 {
		return 0, nil, errors.New("SCAN 返回异常")
	}
	next, e1 := redis.Uint64(row[0], nil)
	keys, e2 := redis.ByteSlices(row[1], nil)
	if e1 != nil || e2 != nil {
		return 0, nil, errors.New("SCAN 游标或键列表异常")
	}
	return next, keys, nil
}

func (c *Client) PTTLs(ctx context.Context, keys [][]byte, limiter *rate.Limiter) ([]int64, error) {
	result := make([]int64, len(keys))
	err := c.attempt(ctx, "PTTL", func(conn redis.Conn) error {
		if err := limiter.WaitN(ctx, len(keys)); err != nil {
			return err
		}
		for _, key := range keys {
			if err := conn.Send("PTTL", key); err != nil {
				return err
			}
		}
		if err := conn.Flush(); err != nil {
			return err
		}
		for i := range keys {
			ttl, err := redis.Int64(conn.Receive())
			if err != nil {
				return err
			}
			if ttl < -2 {
				return errors.New("无效的 PTTL")
			}
			result[i] = ttl
		}
		return nil
	})
	return result, err
}
