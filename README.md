# gdrive-boost

用于 OpenList 的 Google Drive 直连多线程聚合下载服务，附带 Google Front End (GFE) 节点扫描与定时检测脚本。

## 目的

Google Drive API（`www.googleapis.com/drive/v3/files/{id}?alt=media`）不对单连接限速，但在中国大陆普通国际出口线路上，单条 TCP 连接因丢包和乱序通常只能跑 1~3 MiB/s。

本服务部署在 OpenList 同机或同局域网主机上，通过多条直连连接并发拉取 Range 分片并按顺序重组，以单条 HTTP 流返回给浏览器或 WebDAV 客户端，在不走代理的前提下提高直连下载带宽并控制 CPU 与内存占用。

## 功能

- 接入 OpenList：设为 GoogleDrive 存储的 `down_proxy_url` 后，承接网页下载和 WebDAV 302 跳转后的 `GET` / `HEAD` / `Range` / `If-Range` 请求，正文不经 OpenList 转发；支持通过 `-openlist-token` 参数或 `OPENLIST_TOKEN` 环境变量传入令牌。
- 三轨直连调度：同时管理 `h3v6`（IPv6 HTTP/3）、`h3v4`（IPv4 HTTP/3）和 `tcp4`（亚太 GCP IPv4 TCP HTTP/1.1）三类节点池；同地址族 HTTP/3 节点共享单个 UDP socket 与 `quic.Transport`。
- 两级混合零页缓存缓冲：热前沿分片（`cur .. cur+24`）使用独立 `memfd` 并通过 `sendfile` 零拷贝发送；深窗口分片写入预分配并立即 `unlink` 的 `O_DIRECT` 临时文件（`128 KiB` 对齐缓冲，避免 `GOMEMLIMIT=64MiB` 下高并发触发 GC 抖动），绕过内核页缓存并受多会话公平驻留配额约束。
- 连接预热与角色化 IP 分层：空闲时向常用节点保持温连接（TCPv4 默认每 IP `10` 条）；节点按业务实测正文速率动态降权与 `frontline` 隔离（前沿/救援优先锁定实测高速节点），并通过 `GotConn` 在单流持续低速（`< 0.40 MiB/s`）时主动淘汰劣化 ECMP 连接；全部请求校验 `www.googleapis.com` TLS 证书。
- OpenList 缓存与完整性校验：元数据缓存采用 RFC 5861 Stale-While-Revalidate（5 分钟新鲜、60 分钟陈旧可用并后台异步单飞刷新），直链缓存提前 20 分钟异步刷新；按 `sha256 → sha1 → md5` 生成强 `ETag` 并输出 `Last-Modified`，支持强 `ETag` 与日期型 `If-Range`；校验上游 `206` 状态、`Content-Range` 起止/总长、`identity` 编码和 `ETag` 一致性；`401` 合并刷新一次直链，`403` 区分限流重试与配额错误。
- 节点巡检与热重载：`scripts/gdrive-patrol.py` 统一承担 TCPv4 巡检（支持 `--stats-url` 闭环读取实测吞吐降权慢节点）、H3 校验排序与 `--scan-v4` / `--scan-v6` 扫描，主程序每 15 秒按 mtime 热重载列表。

## 实现原理

### 1. 请求接入
1. 客户端通过 OpenList 获取下载地址（网页 `raw_url` 或 WebDAV `302`），直接连接 `gdrive-boost`（默认 `:5249`）。
2. `HEAD` 仅查询 `/api/fs/get`，返回大小、文件名、强 `ETag` 与 `Last-Modified`。
3. `GET` 通过 `singleflight` 并行获取元数据（SWR 缓存）与鉴权直链（缓存 40 分钟，剩余不足 20 分钟时后台刷新），立即输出 `200/206` 响应头并 `Flush`。

### 2. 自适应 H3 抢跑 → 平滑切入少流连续 TCP 长流
- **无固定 H3 前缀墙（`-prefix-mb 0` 自适应）**：按文件体积自动计算起步抢跑区（`≤4 MiB` 全覆盖、`≤32 MiB` 8 MiB、`≤128 MiB` 20 MiB、`>128 MiB` 36 MiB），按 `4×256 KiB → 6×512 KiB → 20×1 MiB → 6×2 MiB` 细粒切分。
- **`32` 路 H3 瞬时抢跑（16 H3v6 + 16 H3v4）**：`t=0` 全员命中已预热 QUIC 连接，前 8 片跨地址族竞速，`~0.4–0.6s` 输出首字节、`~0.9–1.3s` 即可交付前 `24 MiB`；同时 1 路非锁死 TCPv4 兜底 `0..4 MiB`（若 UDP 被限速自动无缝兜底）。
- **平滑退场控制器（每 200ms 闭环）**：实时监测 TCP 长流聚合速率，TCP 跨过 `480 / 720 / 950 Mbps`（或 `ahead ≥ 160 MiB`）时，H3 配额平滑递减 `32 → 16 → 8 → 0`，让在途小片自然读完后完全退出巡航（H3 占比仅 `~1.8%`），CPU 从起步短暂突发迅速跌至低负载巡航；若中段 TCP 劣化且 `ahead < 96 MiB` 则自动重启 H3 协助。
- **`64` 路高单速连续 TCP 长流 + 零绑架动态后缀窃取**：默认启用 `-tcp-coalesce=true`（深窗口合并至 `16 MiB` 连续 Range，配合内核自动调优接收窗 `-rcvbuf-kb 0` 与 `128 KiB` 对齐缓冲），一次 Drive TTFB 连续吞下 16 MiB，将流数与连接开销大幅压低；同时每流实时推进 `streamLead`，一旦慢流阻塞，空闲高速 TCP 立即以新 `streamLease` 窃取尚未开始的尾段（零重复字节，原慢流跨边界自动退出，彻底消除尾块绑架）。

### 3. 前沿无感替换（Shadow-Before-Kill）与平滑防波浪
- **Shadow-Before-Kill 消除骤降归零**：对队首前沿 `cur..cur+10` 的唯一活跃流，慢滴检测绝不先杀连接再等 1.25s TTFB，而是先唤醒监督协程在另一实测高速 IP 启动 Shadow 接替（`≤2 MiB` 前沿空洞优先走 `~450ms` TTFB 的 H3 快补，大块走 TCP 或 4K 对齐互斥后缀拆分 `Split-Suffix`），等替代流在途后再淘汰旧慢流。
- **平滑回压与需求驱动并发**：下游慢写（如 4K 播放器）时平滑递减窗口与 `tcpTarget`，避免阶跃缩窗引发的锯齿振荡；小文件与播放器场景自动收敛到少量并发流，大文件全速场景直接贴满千兆宽带。

### 4. 发送与回收
- 热前沿 `memfd` 分片通过 `io.CopyN` 命中 Go `net/http` `sendfile` 路径零拷贝发送；`O_DIRECT` 深窗口分片通过对齐缓冲读取后直接写出，不污染内核页缓存。
- 单个分片发送完成且所有写引用退出后立即 `Close` 对应文件描述符，即时释放内存或磁盘块。

## 实测开销（2 vCPU 绑核 / `GOMEMLIMIT=64MiB` / 实盘 `O_DIRECT` 同窗 A/B）

- 全场景实测对比（`b3a2f48` 基线 vs `v9.0`，同一时间窗交替运行）：
  - **小文件 `16 MiB`**：`2.20 s` → **`2.05 s`**（`zero100 = 2`，`VmHWM = 29.7 MiB`）。
  - **中文件 `64 MiB`**：`3.76 s`（`143 Mbps`，`maxGap = 1190 ms`）→ **`2.34 s`（`230 Mbps`，提速 `+61%`，`maxGap = 314 ms`）**。
  - **大文件 `2.00 GiB`**：`20.90 ~ 21.32 s`（`96 ~ 98 MiB/s` = `806 ~ 822 Mbps`）→ **`16.79 ~ 17.46 s`（`117 ~ 122 MiB/s` = `984 ~ 1,023 Mbps`，后 1 GiB 稳态冲至 `1,116 ~ 1,670 Mbps`）**。
  - **爬坡节点**：`1M / 4M / 16M / 24M / 64M / 128M` 实测分别达 **`0.49~0.70 s / 0.82~0.96 s / 0.84~1.40 s / 1.10~1.52 s / 1.94~2.41 s / 2.79~3.43 s`**。
  - **平滑度与资源开销**：`zero100` 停顿数从均值 `45.5` 降至 **`24.5`（最低 `16`，减少 `-46%`）**，最大卡顿降至 **`705 ~ 919 ms`**；CPU 从均值 `3.19` 降至 **`2.62 ~ 2.70 CPU·s / GiB`（`-17%`）**；进程峰值 `VmHWM` 从均值 `67.9` 降至 **`52.1 ~ 57.8 MiB`（`-19%`）**；`H3` 占比仅 **`1.8% ~ 1.9%`**；流量放大 `A_body` **`1.019× ~ 1.033×`**；全量 `SHA-256` 校验一致。

## 目录结构

```text
.
├── main.go                          # 服务端入口、连接池、共享 UDP 总线与 HTTP 处理
├── session.go                       # 下载会话、独立分片 memfd、调度与后缀救援
├── spool_linux.go / spool_other.go  # Linux memfd 创建与非 Linux 临时文件回退
├── main_test.go                     # 竞态单元测试（Range/ETag/并发取消/端到端校验）
├── go.mod / go.sum                  # Go 依赖（quic-go / x/sys）
├── scripts/
│   └── gdrive-patrol.py             # 三轨节点定时巡检排序与 H3 扫描脚本
├── ip-lists/
│   ├── direct-ips.txt               # 亚太 GCP TCPv4 节点列表（15 IP）
│   ├── direct-h3-v4.txt             # Google IPv4 HTTP/3 节点列表（19 IP）
│   └── direct-h3-v6.txt             # Google IPv6 HTTP/3 节点列表（16 IP）
└── deploy/
    ├── gdrive-boost.service.example # systemd 服务模板
    ├── gdrive-patrol.service        # 巡检 oneshot 服务
    ├── gdrive-patrol.timer          # 每日 05:37 / 19:37 定时器
    └── 99-z-gdrive-udp-boost.conf   # Linux UDP/QUIC 缓冲 sysctl 配置
```

## 编译与部署

```bash
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o gdrive-boost .
```

```bash
install -m 755 gdrive-boost /usr/local/bin/gdrive-boost
install -m 755 scripts/gdrive-patrol.py /usr/local/bin/gdrive-patrol
mkdir -p /etc/gdrive-boost /var/cache/gdrive-boost
cp ip-lists/*.txt /etc/gdrive-boost/
cp deploy/99-z-gdrive-udp-boost.conf /etc/sysctl.d/ && sysctl --system

# 替换 YOUR_OPENLIST_API_TOKEN 后启动
cp deploy/gdrive-boost.service.example /etc/systemd/system/gdrive-boost.service
cp deploy/gdrive-patrol.service deploy/gdrive-patrol.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now gdrive-boost gdrive-patrol.timer
```

OpenList 中将 GoogleDrive 存储的 `down_proxy_url` 设为 `http://<主机IP>:5249`，`webdav_policy` 设为 `use_proxy_url`。若网络中有透明代理，需将 `ip-lists/` 中的 IP 与 IPv6 流量设为直连。

手动扫描与巡检：
```bash
python3 scripts/gdrive-patrol.py
python3 scripts/gdrive-patrol.py --scan-v4 -o /etc/gdrive-boost/direct-h3-v4.txt
python3 scripts/gdrive-patrol.py --scan-v6 -o /etc/gdrive-boost/direct-h3-v6.txt
```

## 监控接口与 WebDAV 说明

- `GET /healthz`：存活检测。
- `GET /stats`：输出各轨道节点的状态、TTFB、正文速率、有效速率、连接复用率与成功/失败次数。
- `GET /metrics`：输出最近 20 次下载统计（含 `peak_resident_mib`、`h3_body_share_pct`，可通过响应头 `X-Download-ID` 关联）。
- WebDAV：Infuse、VidHub、Kodi、PotPlayer、VLC、rclone、RaiDrive 等跟随 302 的客户端可直接使用。`rclone mount` 建议 `--vfs-cache-mode full --vfs-read-chunk-size 64M --vfs-read-chunk-streams 0`。
