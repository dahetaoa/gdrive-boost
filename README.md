# gdrive-boost

用于 OpenList 的 Google Drive 直连多线程聚合下载服务，附带 Google Front End (GFE) 节点扫描与定时检测脚本。

## 目的

Google Drive API（`www.googleapis.com/drive/v3/files/{id}?alt=media`）不对单连接限速，但在中国大陆普通国际出口线路上，单条 TCP 连接因丢包和乱序通常只能跑 1~3 MiB/s。

本服务部署在 OpenList 同机或同局域网主机上，通过多条直连连接并发拉取 Range 分片并按顺序重组，以单条 HTTP 流返回给浏览器或 WebDAV 客户端，在不走代理的前提下提高直连下载带宽并减少启动等待时间。

## 功能

- 接入 OpenList：设为 GoogleDrive 存储的 `down_proxy_url` 后，承接网页下载和 WebDAV 302 跳转后的 `GET` / `HEAD` / `Range` / `If-Range` 请求，正文不经 OpenList 转发。
- 三轨直连并发：同时调度三类节点池：
  - `h3v6`：Google IPv6 HTTP/3（QUIC / UDP 443）
  - `h3v4`：Google IPv4 HTTP/3（QUIC / UDP 443）
  - `tcp4`：亚太（港/台/日/新）GCP GFE IPv4 TCP（HTTP/1.1）
- 磁盘滑动重组：分片写入已 `unlink` 的本地临时文件，交付完成后通过 `fadvise(POSIX_FADV_DONTNEED)` 和 `fallocate(FALLOC_FL_PUNCH_HOLE)` 释放页缓存和磁盘空间，控制内存占用。
- 连接预热与健康检测：空闲时定期向常用节点发送 `HEAD /generate_204` 保持连接；节点按 `Candidate / Healthy / Quarantined / HalfOpen` 四态管理；全部请求校验 `www.googleapis.com` TLS 证书。
- 校验与重试：校验上游 `206` 状态、`Content-Range` 起止/总长、`identity` 编码和 `ETag` 一致性；`401` 合并刷新一次直链，`403` 读取响应体区分限流重试与配额错误。
- 节点巡检与热重载：脚本定期检测三轨节点并更新列表，主程序每 15 秒检查文件变更并热重载。

## 实测结果

环境：中国电信 1200 Mbps 下行 / 50 Mbps 上行（直连，未走代理）；服务端 2 vCPU / 2 GiB RAM / NVMe SSD；测试文件为 `2.00 GiB`（`2,147,483,648` 字节）单连接顺序下载。

| 场景 | 耗时 | 平均速率 | 有效带宽 | 首字节 TTFB | 3s 累计 | 512 MiB / 1 GiB | 最大间隔 | 流量放大 (`A_body`) | SHA-256 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 单客户端（本机回环） | 19.05 s | 107.49 MiB/s | 901.7 Mbps | 843 ms | 28 MiB | 6.67 / 11.25 s | 559 ms | 1.036× (接口 1.14×) | 一致 |
| 单客户端（有线 #1） | 17.41 s | 117.61 MiB/s | 986.6 Mbps | 472 ms | 146 MiB | 6.50 / 10.39 s | 668 ms | 1.016× | - |
| 单客户端（有线 #2） | 17.13 s | 119.55 MiB/s | 1,002.9 Mbps | 420 ms | 174 MiB | 5.21 / 9.17 s | 455 ms | 1.016× | - |
| 双客户端并发（有线 2G + Wi-Fi 256M） | 20.66 s / 9.75 s | 合计 125.4 MiB/s | 合计 1,058 Mbps | 407 ms | 108 MiB | 7.55 / 13.26 s | 1,015 ms | 1.018× | - |

资源占用（单次 2.00 GiB 下载）：
- 上行流量：约 `32~33 MiB`
- CPU：约 `7.8~8.7 CPU·s / GiB`（2 vCPU 均载约 55%~65%）
- 内存：`VmHWM` 约 `174~224 MiB`（含页缓存 cgroup 峰值：单客户端约 `502 MiB`，双客户端并发约 `633 MiB`）
- `HEAD` 耗时：约 `1 ms`（仅查 OpenList `/api/fs/get` 缓存，不请求 `/api/fs/link`）

## 实现原理

### 1. 请求接入
1. 客户端通过 OpenList 获取下载地址（网页 `raw_url` 或 WebDAV `302`），直接连接 `gdrive-boost`（默认 `:5249`）。
2. `HEAD` 仅查询 `/api/fs/get`，返回大小、文件名与 `ETag`（文件 SHA-256）。
3. `GET` 通过 `singleflight` 并行获取元数据与 Google Drive 鉴权直链（缓存 40 分钟，剩余不足 15 分钟时后台刷新）；先创建临时文件，再写 `200/206` 响应头并 `Flush`。

### 2. 分片与轨道分配
实测显示 `h3v6` 和 `h3v4` 暖连接 TTFB 约为 `370~600 ms`，而亚太 `tcp4` 暖连接 TTFB 约为 `1.1~1.7 s`、正文吞吐更高且 CPU 开销更低。调度按以下方式分配：

- `0 ~ 96 MiB`：按 `2×256 KiB → 3×512 KiB → 6×1 MiB → 10×2 MiB → 17×4 MiB` 切分，由 `h3v6` 和 `h3v4` 在 `t=0` 并发拉取；前 2 个 `256 KiB` 块跨地址族并发竞速一次（额外 512 KiB）。
- `96 MiB` 之后：`tcp4` 在 `t=0` 跳过前 `96 MiB` 直接拉取后续 `4 MiB` 分片，且始终保持在当前发送位置至少 12 个分片之后。当偏移 `>=144 MiB` 且领先发送位置 `>=96 MiB` 时，`tcp4` 将相邻 2 块合并为单次 `8 MiB` Range 请求，仍按 `4 MiB` 逻辑片增量提交。

### 3. 窗口控制、提交与救援
- 字节窗口：派单需满足 `chunk.end <= sent + windowBytes - 1`（单连接起步 `256 MiB`，上限 `320 MiB`；多连接共享 `512 MiB` 进程窗口与全局并发槽）。连续两个 `250 ms` 周期检测到下游写/Flush 阻塞超过 60% 时缩小窗口。
- 单写提交：每个逻辑片使用独立 `commitMu`，只将未提交的连续区间写入临时文件，不覆盖已提交字节。
- 后缀救援与收尾：发送循环在当前块无可读数据时通过通道唤醒救援协程，结合 `350 ms` 滑动速率估算剩余时间；救援仅请求 `[start+avail .. end]` 后缀，换用不同 IP 的暖 H3 节点，受全局救援槽和 `<=5.5%` 投机预算限制。全部块已派发且未完成块 `<=8` 时对剩余块触发后缀救援。

### 4. 发送与回收
- 首个有效字节到达后立即 `Flush`，之后按 `256 KiB` 或 `3 ms` 合并刷写。
- 分片发送完后，等待该片关联协程退出（`attemptWG.Wait()`），再调用 `fadvise(POSIX_FADV_DONTNEED)` 与 `fallocate(FALLOC_FL_PUNCH_HOLE)` 回收页缓存和磁盘块。

### 5. 连接预热与直连要求
- 空闲时每 `22~26 s` 对排名靠前的 `h3v6`/`h3v4` 全部 QUIC lane 与 `tcp4` 发送 `HEAD https://www.googleapis.com/generate_204`，实测连接复用率 92%~94%。
- 若网络中有透明代理，需将 `ip-lists/` 中的节点 IP 与 IPv6 流量设为直连。

## 目录结构

```text
.
├── main.go                          # 主程序源码
├── main_test.go                     # 单元测试（Range/ETag/并发提交/硬窗口/403分类）
├── punch_linux.go                   # Linux fadvise + fallocate 空间回收
├── punch_other.go                   # 非 Linux 平台占位
├── go.mod / go.sum                  # Go 依赖（quic-go / x/sys）
├── scripts/
│   ├── gdrive-patrol.py             # 三轨节点定时巡检与排序脚本
│   └── scan-h3-gfe.py               # Google IPv4 / IPv6 HTTP/3 扫描脚本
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

### 1. 测试与编译
```bash
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o gdrive-boost .
```

### 2. 部署
```bash
install -m 755 gdrive-boost /usr/local/bin/gdrive-boost
install -m 755 scripts/gdrive-patrol.py /usr/local/bin/gdrive-patrol
mkdir -p /etc/gdrive-boost /var/cache/gdrive-boost
cp ip-lists/*.txt /etc/gdrive-boost/

cp deploy/99-z-gdrive-udp-boost.conf /etc/sysctl.d/
sysctl --system

# 替换 YOUR_OPENLIST_API_TOKEN 后启动
cp deploy/gdrive-boost.service.example /etc/systemd/system/gdrive-boost.service
cp deploy/gdrive-patrol.service deploy/gdrive-patrol.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now gdrive-boost gdrive-patrol.timer
```

### 3. OpenList 配置
在 OpenList 的 GoogleDrive 存储设置中：
- 开启 Web 代理，将下载代理 URL（`down_proxy_url`）设为 `http://<主机IP>:5249`。
- 将 WebDAV 策略（`webdav_policy`）设为 `use_proxy_url`。

### 4. 手动扫描节点
```bash
# 刷新 TCPv4 池并校验现有 H3 池
python3 scripts/gdrive-patrol.py

# 重新扫描 Google IPv4 / IPv6 HTTP/3 节点（需支持 --http3-only 的 curl）
python3 scripts/scan-h3-gfe.py --v4 -o /etc/gdrive-boost/direct-h3-v4.txt
python3 scripts/scan-h3-gfe.py --v6 -o /etc/gdrive-boost/direct-h3-v6.txt
```

## 监控接口与 WebDAV 说明

- `GET /healthz`：存活检测。
- `GET /stats`：输出各轨道节点的状态、TTFB、正文速率、有效速率、连接复用率与成功/失败次数。
- `GET /metrics`：输出最近 20 次下载的统计信息（可通过响应头 `X-Download-ID` 关联）。
- WebDAV：Infuse、VidHub、Kodi、PotPlayer、VLC、rclone、RaiDrive 等跟随 302 的客户端可直接使用。使用 `rclone mount` 时可设 `--vfs-cache-mode full --vfs-read-chunk-size 64M --vfs-read-chunk-streams 0`，将并发交由本服务调度。Windows/macOS 系统自带 WebDAV 挂载对跨端口 302 支持不佳。
