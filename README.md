# gdrive-boost

用于 OpenList 的 Google Drive 直连多线程聚合下载服务，附带 Google Front End (GFE) 节点扫描与定时检测脚本。

## 目的

Google Drive API（`www.googleapis.com/drive/v3/files/{id}?alt=media`）不对单连接限速，但在中国大陆普通国际出口线路上，单条 TCP 连接因丢包和乱序通常只能跑 1~3 MiB/s。

本服务部署在 OpenList 同机或同局域网主机上，通过多条直连连接并发拉取 Range 分片并按顺序重组，以单条 HTTP 流返回给浏览器或 WebDAV 客户端，在不走代理的前提下提高直连下载带宽并控制 CPU 与内存占用。

## 功能

- 接入 OpenList：设为 GoogleDrive 存储的 `down_proxy_url` 后，承接网页下载和 WebDAV 302 跳转后的 `GET` / `HEAD` / `Range` / `If-Range` 请求，正文不经 OpenList 转发。
- 三轨直连调度：同时管理 `h3v6`（IPv6 HTTP/3）、`h3v4`（IPv4 HTTP/3）和 `tcp4`（亚太 GCP IPv4 TCP HTTP/1.1）三类节点池；同地址族 HTTP/3 节点共享单个 UDP socket 与 `quic.Transport`。
- 独立分片 `memfd` 与零拷贝发送：Linux 下每个活跃分片使用独立 `memfd`（非 Linux 回退临时文件），顺序通过 `sendfile` 发送至下游并在最后一个读写引用释放后立即关闭 fd，受单连接与全局物理驻留配额约束。
- 连接预热与健康检测：空闲时定期向常用节点发送 `HEAD /generate_204` 保持连接；节点按 `Candidate / Healthy / Quarantined / HalfOpen` 四态管理；全部请求校验 `www.googleapis.com` TLS 证书。
- 校验与重试：校验上游 `206` 状态、`Content-Range` 起止/总长、`identity` 编码和 `ETag` 一致性；`401` 合并刷新一次直链，`403` 读取响应体区分限流重试与配额错误。
- 节点巡检与热重载：`scripts/gdrive-patrol.py` 统一承担 TCPv4 巡检、H3 校验排序与 `--scan-v4` / `--scan-v6` 扫描，主程序每 15 秒热重载列表。

## 实现原理

### 1. 请求接入
1. 客户端通过 OpenList 获取下载地址（网页 `raw_url` 或 WebDAV `302`），直接连接 `gdrive-boost`（默认 `:5249`）。
2. `HEAD` 仅查询 `/api/fs/get`，返回大小、文件名与 `ETag`（文件 SHA-256）。
3. `GET` 通过 `singleflight` 并行获取元数据与鉴权直链（缓存 40 分钟，剩余不足 15 分钟时后台刷新），校验本地 spool 可用后输出 `200/206` 响应头并立即 `Flush`。

### 2. 三轨分工与自适应巡航
- `0 ~ 24 MiB`：按 `2×256 KiB → 3×512 KiB → 6×1 MiB → 8×2 MiB` 切分，由 `h3v6` / `h3v4` 在 `t=0` 并发拉取；前 2 个 `256 KiB` 块跨地址族竞速一次。
- `24 MiB` 之后：`tcp4` 在 `t=0` 同步起步拉取 `4 MiB` 巡航分片（Go TLS 1.3 + `SO_RCVBUF=4 MiB`）。线路可跑满时巡航全部由低 CPU 的 `tcp4` 承担；当 `tcp4` 节点不足或受线路限速且交付速率低于阈值时，H3 最多以 8 个并发槽在前沿 12 块之后辅助补齐带宽。
- 非队首分片在 `64 KiB` 缓冲内聚合后再调用 `WriteAt`，减少 `pwrite` 系统调用与锁竞争；队首及紧邻分片（`cur .. cur+2`）收到即提交。

### 3. 窗口控制、单监督协程与后缀救援
- 逻辑派单窗口（默认 `160 MiB`）与物理驻留上限（单连接 `160 MiB` / 全局 `208 MiB`）协同控制内存峰值，队首分片免受配额阻塞；连续两个 `250 ms` 周期检测到下游写阻塞超过 60% 时缩小窗口。
- 每个下载会话仅运行 1 个 100 ms 监督协程统一处理请求头超时、正文停滞/慢滴超时与前沿（`cur .. cur+3` 及尾段）后缀救援，救援依据 H3 实测 EWMA 速率动态计算 ETA 并受 `3%` 投机预算约束。分片完成时立即取消同分片所有在途竞争请求。

### 4. 发送与回收
- 下游明文 TCP 连接通过 `io.CopyN` 命中 Go `net/http` `sendfile` 路径，零用户态拷贝发送 `memfd` 数据；不支持 `ReaderFrom` 时自动回退 `ReadAt` + `Write`。
- 单个分片发送完成且所有写引用退出后直接 `Close` 对应 `memfd`，即时释放内核页且不修改仍在发送队列中的页。

## 实测开销（2 vCPU / 2 GiB RAM / 2.00 GiB 文件）

- 资源开销（同机 cgroup 实测）：CPU 约 `3.7 ~ 3.9 CPU·s / GiB`（纯 TCP 巡航）；进程 `VmHWM` 约 `51 ~ 63 MiB`（空闲约 `31 ~ 41 MiB`）；cgroup 峰值内存约 `194 ~ 215 MiB`（`memfd` + Go 堆 + socket 缓冲，无磁盘页缓存堆积）。
- 完整性与延迟：首字节约 `380 ~ 490 ms`，下载前后 SHA-256 校验一致，流量放大 `A_body` 约 `1.011× ~ 1.017×`。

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
