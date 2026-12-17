# Redis Inventory

只读盘点 Redis Cluster 各主节点的 Key。生成独立的离线 HTML 报告，按剩余 TTL、一级前缀、二级前缀、业务前缀和主节点汇总。内存数据来自主节点的 `INFO memory`，Key 数量占比不能代表内存占比。

**默认自动识别 Key 前缀，无需配置规则文件。** 自定义业务分组时，用 `-rules` 指定规则文件。未命中规则的 Key 仍按默认方式分类。

## 构建与连接配置

需要 Go 1.22 或更高版本，使用 Go Modules。在仓库根目录执行。若终端中曾设置 `GO111MODULE=off`，请先启用模块模式。仅首次使用时复制连接配置模板，已有 `conf.yml` 时跳过复制步骤。

### Windows PowerShell

```powershell
$env:GO111MODULE = "on"
go build -trimpath -o bin/redis-inventory.exe .
if (-not (Test-Path conf.yml)) { Copy-Item conf.example.yml conf.yml }
```

### Linux 和 macOS

```sh
go build -trimpath -o bin/redis-inventory .
[ -e conf.yml ] || cp conf.example.yml conf.yml
chmod 600 conf.yml
```

编辑本地 `conf.yml`，将 `host: []` 改为实际种子地址列表，格式为 `["host:port", "host:port"]`。空模板会在发起连接前退出。请通过运行环境提供 `REDIS_PASSWORD`，使用 ACL 账号时传入 `-username`。本地的 `conf.yml` 和 `redis-rules.yml` 均已加入 Git 忽略规则。

## 使用示例

以下两种方式任选其一。先运行带 `-check` 的命令预检，核对节点、权限和估算数量，确认集群负载允许后再运行带 `-output` 的命令生成报告。

### 1. 自动识别（默认）

省略 `-rules` 即可。即使目录中存在 `redis-rules.yml`，程序也不会自动加载它。程序按冒号拆分 Key，去掉末段，并识别数字、时间戳、UUID、长十六进制串等动态字段。

**Windows PowerShell**

```powershell
.\bin\redis-inventory.exe -config conf.yml -check
.\bin\redis-inventory.exe -config conf.yml -output redis-report.html
```

**Linux 和 macOS**

```sh
./bin/redis-inventory -config conf.yml -check
./bin/redis-inventory -config conf.yml -output redis-report.html
```

### 2. 自定义规则（可选）

当 Key 的末段是需要保留的固定名称，或中间包含难以自动识别的标识时，可以指定规则。例如，要把不同租户的 `items` 归为同一业务前缀，可在 `redis-rules.yml` 中写入以下规则。

```yaml
rules:
  - pattern: "tenant:*:items"
    name: "tenant:*:items"
```

也可以从 [redis-rules.example.yml](redis-rules.example.yml) 复制包含上述规则的模板。以下命令仅在本地规则文件不存在时复制模板。按实际键名编辑后，再运行预检。

**Windows PowerShell**

```powershell
if (-not (Test-Path redis-rules.yml)) { Copy-Item redis-rules.example.yml redis-rules.yml }

.\bin\redis-inventory.exe -config conf.yml -rules redis-rules.yml -check
.\bin\redis-inventory.exe -config conf.yml -rules redis-rules.yml -output redis-report-custom.html
```

**Linux 和 macOS**

```sh
[ -e redis-rules.yml ] || cp redis-rules.example.yml redis-rules.yml
chmod 600 redis-rules.yml

./bin/redis-inventory -config conf.yml -rules redis-rules.yml -check
./bin/redis-inventory -config conf.yml -rules redis-rules.yml -output redis-report-custom.html
```

### 业务前缀对比

| 示例 Key | 自动识别 | 使用上述租户规则 |
|---|---|---|
| `tenant:alpha:items` | `tenant:alpha` | `tenant:*:items` |
| `tenant:beta:items` | `tenant:beta` | `tenant:*:items` |
| `user:info:123456` | `user:info` | `user:info`（未命中规则） |
| `cache:123:slot:456` | `cache:*:slot` | `cache:*:slot`（未命中规则） |

## 连接和权限

- 默认读取 `ext.redisc.dbs` 中 `key: redisc_db` 的条目。用 `-db-key` 选择其他条目。缺省的 `host`、`password` 或 `proxyips` 可继承上层设置。已设置的 `REDIS_PASSWORD` 会覆盖文件中的密码，包括空字符串。
- 可用 `-addrs` 传入逗号分隔的种子地址并跳过配置文件。客户端通过普通 TCP 直接连接主节点，请使用可信网络。集群公布地址需转换时，在 `proxyips` 配置源 IP 到目标 IP 的映射，端口保持不变。
- 只使用认证、`CLUSTER SLOTS`、`DBSIZE`、`INFO memory`、`SCAN` 和 `PTTL`。不读取 Value，不逐键查询内存。建议使用专用只读账号。
- 预检在每个主节点读取一小批键并尝试查询首个键的 PTTL。首批为空时该节点的 PTTL 权限未经验证，请留意提示。
- 发生节点读取失败或前后槽位拓扑不一致时，报告会标记不完整并以非零状态退出。扫描期间新增、删除或更新的 Key 可能影响结果。

## 分类与数据保护

- 规则按文件顺序匹配整个键名，`*` 只匹配一个冒号分隔段，`name` 为报告中的固定业务名称。示例仅演示格式。规则中的通配段也会在一级和二级前缀中隐藏。
- 自动识别可能将中间字段中的非标准标识当作静态前缀。若这些字段含有敏感信息，请用规则中的 `*` 隐藏它们。
- 17 档剩余生命周期包含永久有效，时间区间左开右闭，首个有效区间包含零。扫描期间失效的键另计。重复键按首次有效观察去重。
- HTML 每级默认展示 Key 总数最多的 10,000 个前缀。其余前缀的 17 档明细写入同目录的 `*-prefixes.csv`，并计入 HTML 汇总行。区间排行仅比较主表中单独列出的前缀。每次运行请使用独立的输出文件名，并将同批 HTML 和 CSV 一起保管。
- 报告和日志可能包含实际主节点地址与业务标识。临时分区可能含前缀文本。请限制目录访问，分享前检查内容。不要把真实连接参数、密码或业务规则写入示例文件和测试代码。

## 负载与磁盘

默认 `-workers 1 -qps 1000 -batch-size 200 -scan-count 500 -timeout 3s -retries 2 -progress 10s`。多个线程共享 PTTL 限速，允许单批突发。SCAN 的 COUNT 是提示值，SCAN 本身没有独立限速。建议在低峰期运行，观察集群延迟并按需降低速率。完整参数见 `-help`。

使用 SHA-256 指纹在本地分区去重。通过 `-temp-dir` 指定已有的临时目录。每千万条有效记录的基础分区约需 448 MiB，分区再拆分、超额前缀和报告还需额外磁盘空间。可通过 `-max-prefixes` 调整各级主表展示上限。

## 本地验证

测试使用回环地址上的模拟集群与合成键名，无需 Redis 服务或真实配置。最后一项为可选的千万条本地记录基准。

```sh
go test ./... -count=1 -timeout=60s
go vet ./...
go test . -run '^$' -bench TenMillion -benchtime=1x -timeout=5m
```
