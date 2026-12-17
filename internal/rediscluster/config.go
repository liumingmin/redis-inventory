// Package rediscluster implements read-only Redis Cluster discovery and inventory.
package rediscluster

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v2"
)

type Config struct {
	Path, DBKey, Addrs, Username, Password string
	Seeds                                  []string
	ProxyIPs                               map[string]string
	Timeout                                time.Duration
	Retries                                int
}

func (o *Config) Flags(f *flag.FlagSet) {
	f.StringVar(&o.Path, "config", "conf.yml", "读取 ext.redisc.dbs 的 YAML 配置")
	f.StringVar(&o.DBKey, "db-key", "redisc_db", "集群配置 key")
	f.StringVar(&o.Addrs, "addrs", "", "逗号分隔的种子 host:port，指定后跳过配置文件，密码取 REDIS_PASSWORD")
	f.StringVar(&o.Username, "username", "", "Redis ACL 用户名")
	f.IntVar(&o.Retries, "retries", 2, "只读命令网络失败重试次数")
	f.DurationVar(&o.Timeout, "timeout", 3*time.Second, "Redis 连接及读写超时")
}

type hostList []string

func (h *hostList) UnmarshalYAML(decode func(interface{}) error) error {
	var list []string
	if err := decode(&list); err == nil {
		*h = list
		return nil
	}
	var single string
	if err := decode(&single); err != nil {
		return err
	}
	if single != "" {
		*h = []string{single}
	}
	return nil
}

type redisConfig struct {
	Host          hostList
	Key, Password string
	ProxyIPs      map[string]string
}

func (o *Config) Configure() error {
	if o.Retries < 0 || o.Timeout <= 0 {
		return errors.New("超时必须为正数，重试次数不能为负")
	}
	o.Seeds, o.ProxyIPs, o.Password = nil, nil, ""
	if o.Addrs != "" {
		o.Seeds = strings.Split(o.Addrs, ",")
	} else {
		var cfg struct {
			Ext struct {
				Redisc struct {
					Host     hostList
					Password string
					ProxyIPs map[string]string
					Dbs      []redisConfig
				}
			}
		}
		data, err := os.ReadFile(o.Path)
		if err != nil {
			return err
		}
		if err = yaml.Unmarshal(data, &cfg); err != nil {
			return errors.New("无法解析 Redis 配置，请检查 ext.redisc.dbs")
		}
		cluster := cfg.Ext.Redisc
		for _, db := range cluster.Dbs {
			if db.Key != o.DBKey {
				continue
			}
			o.Seeds = db.Host
			o.ProxyIPs = db.ProxyIPs
			if o.ProxyIPs == nil {
				o.ProxyIPs = cluster.ProxyIPs
			}
			if len(o.Seeds) == 0 {
				o.Seeds = cluster.Host
			}
			o.Password = db.Password
			if o.Password == "" {
				o.Password = cluster.Password
			}
			break
		}
	}
	if len(o.Seeds) == 0 {
		return fmt.Errorf("未找到 %q 的集群种子地址", o.DBKey)
	}
	for i, seed := range o.Seeds {
		o.Seeds[i] = strings.TrimSpace(seed)
		host, port, err := net.SplitHostPort(o.Seeds[i])
		if err != nil || host == "" || port == "" || strings.ContainsAny(host, "@/") {
			return errors.New("种子地址格式应为 host:port，不要包含密码")
		}
	}
	if secret, ok := os.LookupEnv("REDIS_PASSWORD"); ok {
		o.Password = secret
	}
	return nil
}
