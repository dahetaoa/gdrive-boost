# gdrive-boost

面向 OpenList（网页下载与 WebDAV）的 Google Drive 纯直连多线程聚合加速服务，以及配套的 Google Front End (GFE) 节点扫描与巡检脚本。

## 项目目的

Google Drive API（`www.googleapis.com/drive/v3/files/{id}?alt=media`）服务端本身不对单连接限速，但在中国大陆普通民用国际出口（如电信 163）上，单条 TCP 连接受丢包、乱序和拥塞控制影响，下载速率通常只有 1~3 MiB/s。

本项目用于在不消耗任何代理节点流量的前提下，在局域网本地节点（如 2 vCPU / 2 GiB RAM 的软路由旁挂主机）对多条直连通道做分片并发聚合，再以单条普通 HTTP 顺序流返回给浏览器或 WebDAV 客户端，使直连下载能够接近千兆宽带上限并缩短起步等待时间。

## 核心功能

- **OpenList 透明接入**：配置为 GoogleDrive 存储的 `down_proxy_url` 后，浏览器下载与支持 302 跳转的 WebDAV 客户端（如 Infuse、VidHub、rclone、RaiDrive 等）均可直接由本服务承接 `GET` / `HEAD` / `Range` / `If-Range` 请求，不经过 OpenList 转发正文。
- **三轨纯直连聚合**：同时调度三条相互独立的直连传输轨道，避开单协议 QoS 瓶颈：
  - `h3v6`：Google 自有 IPv6 HTTP/3（QUIC / UDP 443）节点池
  - `h3v4`：Google 自有未封锁 IPv4 HTTP/3（QUIC / UDP 443）节点池
  - `tcp4`：亚太区域（港/台/日/新）GCP GFE IPv4 TCP（HTTP/1.1）节点池
- **低内存 SSD 滑动重组**：使用已 `unlink` 的本地磁盘临时文件（Spool）承载乱序分片重组，交付后经 `fadvise(POSIX_FADV_DONTNEED)` 与 `fallocate(FALLOC_FL_PUNCH_HOLE)` 即时释放页缓存和磁盘块，避免大并发缓存引发内存溢出。
- **连接预热与健康管理**：空闲期自动维护顶层 H3/TCP 空闲连接；节点采用 `Candidate / Healthy / Quarantined / HalfOpen` 四态隔离；所有请求严格校验 `www.googleapis.com` TLS 证书。
- **协议与数据一致性保障**：严格校验上游 `206 Partial Content`、`Content-Range` 起止/总长、`identity` 编码与 `ETag` 一致性；对 `401` 做 singleflight 刷新，对 `403` 解析错误体区分限流重试与硬配额错误。
- **自动巡检与热重载**：配套脚本定时检测三轨节点延迟、刷新 IP 列表并同步 Top-4 低延迟节点至旁路 DNS（`honk-core` / `dae`）；主程序每 15 秒自动热重载节点文件。

## 实测效果

测试环境：中国电信 1200 Mbps 下行 / 50 Mbps 上行（实测物理下行平台约 1,336 Mbps），纯直连零代理流量；服务端为 2 vCPU (Ryzen 5 3500X) / 2 GiB RAM / NVMe SSD 虚拟机；测试文件为 `2.00 GiB`（`2,147,483,648` 字节）单连接顺序下载。

| 测试场景 | 完成时间 | 平均速率 | 有效带宽 | 首字节 TTFB | 3s 累计交付 | 512 MiB / 1 GiB 用时 | 最大接收间隔 | 正文流量放大 (`A_body`) | 整文件 SHA-256 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 早期无硬窗版本 (v6.1 基线) | 24.30 s | 84.28 MiB/s | 707.0 Mbps | 471 ms | 34 MiB | ~11.2 / 16.6 s | 2,415 ms | ~1.6× (接口 1.64×) | - |
| 当前版本 (v7.5, 本机回环) | 19.05 s | 107.49 MiB/s | 901.7 Mbps | 843 ms | 28 MiB | 6.67 / 11.25 s | 559 ms | 1.036× (接口 1.14×) | 一致 |
| 当前版本 (v7.5, 有线客户端 #1) | 17.41 s | 117.61 MiB/s | 986.6 Mbps | 472 ms | 146 MiB | 6.50 / 10.39 s | 668 ms | 1.016× | - |
| 当前版本 (v7.5, 有线客户端 #2) | 17.13 s | 119.55 MiB/s | 1,002.9 Mbps | 420 ms | 174 MiB | 5.21 / 9.17 s | 455 ms | 1.016× | - |
| 双客户端并发 (有线 2G + Wi-Fi 256M) | 20.66 s / 9.75 s | 合计 125.4 MiB/s | 合计 1,058 Mbps | 407 ms | 108 MiB | 7.55 / 13.26 s | 1,015 ms | 1.018× | - |

资源消耗（单次 2.00 GiB 满速下载）：
- 上行 ACK 流量：约 `32~33 MiB`（不触碰 50 Mbps 上行瓶颈）
- CPU 消耗：约 `7.8~8.7 CPU·s / GiB`（2 vCPU 均载约 55%~65%）
- 进程内存：运行期 `VmHWM` 约 `174~224 MiB`（含页缓存 cgroup 峰值：单客户端约 `502 MiB`，双客户端并发约 `633 MiB`，完成后自动回落）
- `HEAD` 请求响应：约 `1 ms`（直接命中 OpenList 元数据缓存，不调用 `/api/fs/link`）

## 实现原理

### 1. 请求入口与控制面
1. 客户端通过 OpenList 获取下载直链（网页 `raw_url` 或 WebDAV `302 Found`），直接连接 `gdrive-boost`（默认 `:5249`）。
2. `HEAD` 请求仅查询 OpenList `/api/fs/get` 返回大小、文件名与 `ETag`（来自文件 SHA-256）。
3. `GET` 请求通过 `singleflight` 并行获取文件元数据与 Google Drive 鉴权直链（链接缓存 40 分钟，剩余不足 15 分钟时后台异步续期）；先创建已 `unlink` 的 Spool 临时文件，再提交 `200/206` 响应头并立即 `Flush`。

### 2. 快慢轨道分工（Sprinter-Freight）
对 51 个直连节点的实测表明三条轨道特性差异明显：`h3v6` 与 `h3v4` 暖连接 TTFB 低（约 `370~600 ms`），而亚太 GCP `tcp4` 暖连接 TTFB 偏高（约 `1.1~1.7 s`）但单流正文吞吐高且内核 CPU 开销低。调度器按此分工：

- **前缀与桥接区（`0 ~ 96 MiB`）**：按 `2×256 KiB → 3×512 KiB → 6×1 MiB → 10×2 MiB → 17×4 MiB` 切分，全部交由预热就绪的 `h3v6` + `h3v4` 在 `t=0` 并行发起；仅对前 2 个 `256 KiB` 块启用跨地址族 2× 竞速（总冗余 512 KiB）。
- **深水货运区（`96 MiB` 往后）**：`tcp4` 在 `t=0` 同步跳过前 `96 MiB` 直接拉取后续 `4 MiB` 分片（且全程隔离在当前消费位置至少 12 个分片之后），使其 `1.2 s` TTFB 在 H3 交付前段期间自然消化。当偏移 `>=144 MiB` 且领先消费位置 `>=96 MiB` 时，`tcp4` 将相邻 2 块合并为单次 `8 MiB` Range 请求以摊薄请求头开销并降低 API QPS，同时仍按 `4 MiB` 逻辑片增量提交。

### 3. 硬窗口、唯一提交与事件驱动后缀救援
- **端到端字节硬窗口**：所有派单强制满足 `chunk.end <= sent + windowBytes - 1`（单连接初始 `256 MiB`，无下游背压时可平滑扩至 `320 MiB`；多下载共享 `512 MiB` 进程窗口总账与全局并发槽）。仅当连续观测到下游写/Flush 阻塞（如慢速 Wi-Fi 或暂停）时才缩窗。
- **唯一写提交**：每个逻辑分片由独立的 `commitMu` 串行提交，仅将严格未提交的连续字节写入 Spool，已发布字节永不覆盖。
- **后缀救援与尾段收尾**：当下游读取在当前块 `cur` 耗尽可用字节时，立即通过事件通道唤醒救援协程，结合 `350 ms` 滑动速率估算 ETA；只请求未提交后缀 `[start+avail .. end]` 切入跨族暖 H3 节点，并受全局 `specSlots` 与按单次 attempt 结算的投机预算（`<=5.5%`）约束。全部区间派发完且剩余未完成块 `<=8` 时触发全局尾段收尾。

### 4. 流式交付与空间回收
- 首个有效字节到达立即 `Flush`，后续按 `256 KiB` 或 `3 ms` 合并刷写。
- 每个分片交付完毕后，异步等待该分片全部关联协程退出（`attemptWG.Wait()`），再调用 `fadvise(POSIX_FADV_DONTNEED)` 与 `fallocate(FALLOC_FL_PUNCH_HOLE)` 释放页缓存和磁盘空间。

### 5. 预热与节点巡检
- 进程空闲时每 `22~26 s` 向排序靠前的 `h3v6`/`h3v4` 全部 QUIC lane 与 `tcp4` 并行发送 `HEAD https://www.googleapis.com/generate_204`，维持高连接复用率（实测 92%~94%）。
- 旁路网关（如 `honk-core` / `dae`）对节点池全部网段与 IPv6 配置 `direct(must)`，确保直连流量不经代理。

## 目录结构

```text
.
├── main.go                              # 主程序源码（v7.5）
├── main_test.go                         # 单元测试（Range/ETag/并发提交/硬窗口/403分类等）
├── punch_linux.go                       # Linux fadvise + fallocate 打洞实现
├── punch_other.go                       # 非 Linux 平台编译占位
├── go.mod / go.sum                      # Go 模块依赖（quic-go）
├── scripts/
│   ├── gdrive-patrol.py                 # 定时三轨节点巡检、排序与 Proxy hosts 同步脚本
│   └── scan-h3-gfe.py                   # Google IPv4 / IPv6 HTTP/3 GFE 独立扫描脚本
├── ip-lists/
│   ├── direct-ips.txt                   # 实测亚太 GCP TCPv4 节点列表（15 IP）
│   ├── direct-h3-v4.txt                 # 实测 Google IPv4 HTTP/3 节点列表（19 IP）
│   ├── direct-h3-v6.txt                 # 实测 Google IPv6 HTTP/3 节点列表（16 IP）
│   └── gdrive-direct-hosts.txt          # 旁路 DNS hosts 模板（Top-4 低延迟 IP）
└── deploy/
    ├── gdrive-boost.service.example     # systemd 服务配置模板
    ├── gdrive-patrol.service            # 巡检 oneshot systemd 服务
    ├── gdrive-patrol.timer              # 每日 05:37 / 19:37 定时器
    ├── 99-z-gdrive-udp-boost.conf       # Linux UDP/QUIC 缓冲区 sysctl 配置
    └── honk-direct-routing.dae.example  # honk-core / dae 直连分流规则片段
```

## 编译与部署

### 1. 运行测试与交叉编译
```bash
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o gdrive-boost .
```

### 2. 部署到 Linux 节点
```bash
# 安装二进制、IP 列表与巡检脚本
install -m 755 gdrive-boost /usr/local/bin/gdrive-boost
install -m 755 scripts/gdrive-patrol.py /usr/local/bin/gdrive-patrol
mkdir -p /etc/gdrive-boost /var/cache/gdrive-boost
cp ip-lists/*.txt /etc/gdrive-boost/

# 应用 UDP/QUIC 内核缓冲配置
cp deploy/99-z-gdrive-udp-boost.conf /etc/sysctl.d/
sysctl --system

# 配置 systemd 服务（请替换 YOUR_OPENLIST_API_TOKEN）
cp deploy/gdrive-boost.service.example /etc/systemd/system/gdrive-boost.service
cp deploy/gdrive-patrol.service deploy/gdrive-patrol.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now gdrive-boost gdrive-patrol.timer
```

### 3. OpenList 与旁路路由配置
1. 在 OpenList 的 GoogleDrive 存储设置中：
   - 开启 **Web 代理**，将 **下载代理 URL (`down_proxy_url`)** 设为 `http://<本机LAN_IP>:5249`；
   - **WebDAV 策略 (`webdav_policy`)** 设为 `use_proxy_url`，确保 WebDAV 读取同步走加速服务。
2. 在旁路网关（如 `honk-core` / `dae`）中按 `deploy/honk-direct-routing.dae.example` 添加直连规则，保证节点池不走代理。

### 4. 手动扫描节点
```bash
# 刷新 TCPv4 池并校验现有 H3 池（支持环境变量 GDRIVE_PROXY_HOST / GDRIVE_PROXY_SYNC_KEY）
python3 scripts/gdrive-patrol.py

# 重新扫描 Google IPv4 / IPv6 HTTP/3 节点（需要支持 --http3-only 的 curl）
python3 scripts/scan-h3-gfe.py --v4 -o /etc/gdrive-boost/direct-h3-v4.txt
python3 scripts/scan-h3-gfe.py --v6 -o /etc/gdrive-boost/direct-h3-v6.txt
```

## 监控接口与 WebDAV 说明

- `GET /healthz`：存活检测。
- `GET /stats`：输出三轨全部节点的状态、TTFB、正文速率、有效速率、连接复用率与成功/失败计数。
- `GET /metrics`：输出最近 20 次下载的详细指标（`a_body`、`handoff_gap_ms`、`max_writer_gap_ms`、`peak_ahead_mib`、`reused_conn_pct` 等，可通过响应头 `X-Download-ID` 精确关联）。
- **WebDAV 客户端建议**：Infuse、VidHub、Kodi、PotPlayer、VLC、rclone、RaiDrive 等原生跟随 302 的客户端可直接使用。若使用 `rclone mount`，建议启用大块顺序预读并将单流并发交给本服务统一调度（例如 `--vfs-cache-mode full --vfs-read-chunk-size 64M --vfs-read-chunk-streams 0`）。Windows/macOS 系统自带 WebDAV 挂载组件对跨端口 302 兼容性较差，不建议直接使用。
