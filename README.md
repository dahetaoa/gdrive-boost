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

### 2. 阶梯爬坡、双轨兜底与独立巡航
- `0 ~ 2 MiB` 极短前缀：按 `2×256 KiB → 3×512 KiB` 切分，由 `h3v6` / `h3v4`（12+12 并发，前 5 片跨地址族竞速）保 `~400–700 ms` 首字节；同时在 `t=0` 启动 `2` 路高速 TCPv4 兜底（与 H3 分配解耦），保证即使晚高峰 UDP 丢包也能在 `~1.5–2.0 s` 内完成 `0 ~ 2 MiB`。
- `2 ~ 50 MiB` 阶梯爬坡：`2 ~ 18 MiB` 切成 `16×1 MiB`（前 `10×1 MiB` 在 `t=0` 启用跨 IP 双路对冲消除尾延迟），`18 ~ 50 MiB` 切成 `16×2 MiB`，`50 MiB` 起进入 `4 MiB` 独立巡航分片（默认关闭多块合并以消除慢流尾块绑架）。
- `144` 路 TCPv4 巡航并发（`SO_RCVBUF = 1 MiB`）在 `t=0` 即刻拉起，逻辑窗口起步 `640 MiB` 并线性放开至 `896 MiB`，深窗口分片直写 `O_DIRECT` 临时文件（`128 KiB` 对齐缓冲），不进内核页缓存、不涨 Go 堆。

### 3. 前沿保护、互斥后缀拆分与 ECMP 优胜劣汰
- 每个下载会话运行 1 个 100 ms 监督协程，通过 `httptrace.GotFirstResponseByte` 精确记录响应头时刻，在 `cur .. cur+56` 深度前瞻窗口内提前识别慢分片；`specSlots`（默认 32）为前沿 `cur .. cur+16` 预留 12 个专用槽位，避免被远端耗尽。
- 对 `cur+32` 内进展偏慢但仍在传输的 `4 MiB` 分片，采用**互斥后缀拆分（Split-Suffix Work Stealing）**：在 4K 对齐中点切分，由另一高速 TCP 节点拉取后半段并在 `commitBytes` 中原子拼接，几乎零重复流量且减半尾块耗时；停滞或无响应头分片由高速 TCP 节点在多 IP 排除集上执行后缀救援。
- 慢滴连接检测（`4 MiB` 分片持续 `<70 KiB/100ms` 达 1.2s、`1 MiB` 分片 `<50 KiB/100ms` 达 1.0s，且未临近收尾）主动断开劣化 ECMP 连接并仅对该节点做软降权，避免误隔离整台健康 GFE；已完成但正文速率 `<0.40 MiB/s` 的 TCP 连接在结束后关闭，保留高速温连接复用。

### 4. 发送与回收
- 热前沿 `memfd` 分片通过 `io.CopyN` 命中 Go `net/http` `sendfile` 路径零拷贝发送；`O_DIRECT` 深窗口分片通过对齐缓冲读取后直接写出，不污染内核页缓存。
- 单个分片发送完成且所有写引用退出后立即 `Close` 对应文件描述符，即时释放内存或磁盘块。

## 实测开销（2 vCPU 绑核 / `GOMEMLIMIT=64MiB` / 2.00 GiB 晚高峰同窗 A/B）

- 晚高峰实测对比（`b3a2f48` 基线 vs `v8.1`，实盘 `O_DIRECT`）：
  - 2.00 GiB 均速：`40.4 ~ 42.5 MiB/s`（`48.2 ~ 50.7 s`）→ **`89.4 ~ 94.8 MiB/s`（`21.6 ~ 22.9 s`，提速 `+121%`，接近同窗 15 IP 物理极限 `97.8 MiB/s` 的 `97%`；后 1 GiB 稳态达 `110 ~ 131 MiB/s` / 最高 `1,424 Mbps`）**。
  - 爬坡节点：`1024 MiB` 从 `30.8 ~ 34.1 s` 缩短至 **`13.5 ~ 13.8 s`**（缩短 `58%`），`512 MiB` 从 `18.8 ~ 22.4 s` 缩短至 **`9.4 ~ 10.1 s`**，`4 MiB / 16 MiB` 缩短至 **`1.9 ~ 2.5 s / 2.8 ~ 4.0 s`**，`zero100` 停顿减少 `64% ~ 75%`。
  - 资源开销：CPU `2.58 ~ 2.83 CPU·s / GiB`（与基线 `2.35 ~ 3.05` 持平）；进程峰值 `VmHWM` **`61.7 ~ 62.9 MiB`**（低于基线 `67.8 ~ 71.0 MiB`）；一级 `memfd` 驻留峰值 **`16.2 ~ 20.8 MiB`**（较基线降低约 `69%`）；流量放大 `A_body` **`1.025× ~ 1.039×`**；全量 `SHA-256` 校验一致。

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
