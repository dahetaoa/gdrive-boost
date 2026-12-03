# gdrive-boost

用于 OpenList 的 Google Drive 直连多线程聚合下载服务，附带 Google Front End (GFE) 节点扫描与定时检测脚本。

## 目的

Google Drive API（`www.googleapis.com/drive/v3/files/{id}?alt=media`）不对单连接限速，但在中国大陆普通国际出口线路上，单条 TCP 连接因丢包和乱序通常只能跑 1~3 MiB/s。

本服务部署在 OpenList 同机或同局域网主机上，通过多条直连连接并发拉取 Range 分片并按顺序重组，以单条 HTTP 流返回给浏览器或 WebDAV 客户端，在不走代理的前提下提高直连下载带宽并控制 CPU 与内存占用。

## 功能

- 接入 OpenList：设为 GoogleDrive 存储的 `down_proxy_url` 后，承接网页下载和 WebDAV 302 跳转后的 `GET` / `HEAD` / `Range` / `If-Range` 请求，正文不经 OpenList 转发；支持通过 `-openlist-token` 参数或 `OPENLIST_TOKEN` 环境变量传入令牌。
- 三轨直连调度：同时管理 `h3v6`（IPv6 HTTP/3）、`h3v4`（IPv4 HTTP/3）和 `tcp4`（亚太 GCP IPv4 TCP HTTP/1.1）三类节点池；同地址族 HTTP/3 节点共享单个 UDP socket 与 `quic.Transport`。
- 两级混合零页缓存缓冲：热前沿分片（`cur .. cur+24`）使用独立 `memfd` 并通过 `sendfile` 零拷贝发送；深窗口分片写入预分配并立即 `unlink` 的 `O_DIRECT` 临时文件（512 KiB 对齐批写/读），绕过内核页缓存并受多会话公平驻留配额约束。
- 连接预热与健康检测：空闲时定期向常用节点发送 `HEAD /generate_204` 保持连接；节点按 `Candidate / Healthy / Quarantined / HalfOpen` 四态管理；巡航按实测吞吐加权优先分配给高吞吐节点；全部请求校验 `www.googleapis.com` TLS 证书。
- 校验与重试：按 `sha256 → sha1 → md5` 生成强 `ETag` 并输出 `Last-Modified`，支持强 `ETag` 与日期型 `If-Range`；校验上游 `206` 状态、`Content-Range` 起止/总长、`identity` 编码和 `ETag` 一致性；`401` 合并刷新一次直链，`403` 读取响应体区分限流重试与配额错误。
- 节点巡检与热重载：`scripts/gdrive-patrol.py` 统一承担 TCPv4 巡检、H3 校验排序与 `--scan-v4` / `--scan-v6` 扫描（启动前检查 `curl` HTTP/3 支持，IP 集合无变化时不重写），主程序每 15 秒按 mtime 热重载列表。

## 实现原理

### 1. 请求接入
1. 客户端通过 OpenList 获取下载地址（网页 `raw_url` 或 WebDAV `302`），直接连接 `gdrive-boost`（默认 `:5249`）。
2. `HEAD` 仅查询 `/api/fs/get`，返回大小、文件名与 `ETag`（文件 SHA-256）。
3. `GET` 通过 `singleflight` 并行获取元数据与鉴权直链（缓存 40 分钟，剩余不足 15 分钟时后台刷新），校验本地 spool 可用后输出 `200/206` 响应头并立即 `Flush`。

### 2. 三轨分工与流式合并巡航
- `0 ~ 24 MiB`：按 `2×256 KiB → 3×512 KiB → 6×1 MiB → 8×2 MiB` 切分，由 `h3v6` / `h3v4`（12+12 并发）在 `t=0` 并发拉取；前 2 个 `256 KiB` 块跨地址族竞速一次。
- `24 MiB` 之后：`tcp4`（72 并发）在 `t=0` 同步起步拉取逻辑 `4 MiB` 巡航分片（Go TLS 1.3 + `SO_RCVBUF=2 MiB`）。前段 `0 ~ 96 MiB` 保持单块直拉保爬坡，之后按距队首距离将连续 `2~3` 个分片（`8~12 MiB`）合并为单次 HTTP Range 请求流式写入，摊薄 Drive 后端首字节延迟并减少上游请求数；当 `tcp4` 健康节点不足时自动由 H3 补位。
- 热前沿分片（`cur .. cur+24`）直接写入独立 `memfd`（队首收到即提交，其余按 `64 KiB` 聚批）；深窗口分片（`> cur+24`）写入预分配的 `O_DIRECT` 临时文件（`512 KiB` 对齐聚批），不占用内核页缓存。

### 3. 窗口控制、单监督协程与后缀救援
- 逻辑派单窗口从 `160 MiB` 起步，随已交付字节按 `160 MiB + 2×sent` 平滑线性放开至 `576 MiB`（避免开局远端流抢占前段爬坡带宽），与一级 `memfd` 驻留上限（单连接 `112 MiB` / 全局 `160 MiB`，多会话按连接数公平切分）协同工作；连续两个 `250 ms` 周期检测到下游写阻塞超过 60% 时缩小窗口。
- 每个下载会话运行 1 个 100 ms 监督协程统一处理请求头超时、正文停滞/慢滴超时与前沿后缀救援，救援依据 TCP/H3 实测 EWMA 速率动态选择更快轨道并受投机预算约束。分片完成时立即取消同分片所有在途竞争请求；单块重试第 1 轮优先在同轨换 IP 执行。

### 4. 发送与回收
- 热前沿 `memfd` 分片通过 `io.CopyN` 命中 Go `net/http` `sendfile` 路径零拷贝发送；`O_DIRECT` 深窗口分片通过 `512 KiB` 对齐缓冲读取后直接写出，同样不污染内核页缓存。
- 单个分片发送完成且所有写引用退出后立即 `Close` 对应文件描述符，即时释放内存或磁盘块。

## 实测开销（2 vCPU / 2 GiB RAM / 2.00 GiB 有线下载）

- 资源开销（同机 cgroup 实测）：CPU 约 `3.4 ~ 3.8 CPU·s / GiB`；进程 `VmHWM` 约 `71 MiB`；cgroup 峰值内存约 `189 ~ 216 MiB`。
- 速度与完整性：首字节约 `470 ~ 630 ms`，前 `128 MiB` 爬坡约 `3.8 ~ 6.7 s`，2.00 GiB 有线均速 `64.1 ~ 73.2 MiB/s`（`538 ~ 614 Mbps`），下载前后 `SHA-256` 校验一致，流量放大 `A_body` 约 `1.011× ~ 1.016×`。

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
