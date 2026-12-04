# gdrive-boost

简体中文 | [English](README.en.md)

面向OpenList的Google Drive国内免代理直连加速服务，不走代理即可跑满千兆宽带

Google Drive官方API（`www.googleapis.com`）不对单连接限速，但在中国大陆普通国际出口线路上，单条连接受丢包和延迟影响通常只有1~3 MiB/s

`gdrive-boost` 部署在OpenList同机或同局域网主机，通过多条国内直连节点并发拉取Range分片并按顺序重组为单条HTTP流输出，在不经过任何代理的前提下跑满千兆下载带宽，同时保持低CPU与低内存占用

**适用对象**

- **OpenList / WebDAV用户** — 配置为GoogleDrive存储的下载代理，支持网页直接下载以及Infuse、VidHub、Kodi、PotPlayer、VLC、rclone等302播放与挂载客户端
- **NAS / 软路由低配主机** — 2 vCPU与64 MiB内存限制下即可稳定满速，不污染系统页缓存

---

## 功能

- **国内免代理直连多轨并发**：直连国内可用的Google GFE IPv4/IPv6（HTTP/3）与亚太GCP IPv4（TCP）节点池；起步阶段由HTTP/3低延迟抢跑，随后平滑切换至多路TCP长流满速巡航，全部请求校验 `www.googleapis.com` TLS证书
- **无缝接入OpenList与WebDAV**：设为GoogleDrive存储的 `down_proxy_url` 后承接网页下载与WebDAV 302跳转，完整支持 `GET` / `HEAD` / `Range` / `If-Range` 与强 `ETag` 校验，文件正文不经过OpenList转发
- **低资源占用与抗卡顿**：采用内存零拷贝（`memfd` + `sendfile`）与 `O_DIRECT` 两级缓冲，避免撑爆内核页缓存；慢连接自动降权淘汰并提前切流补齐，兼顾4K影音秒开与大文件全速下载
- **国内直连节点自动巡检**：内置 `scripts/gdrive-patrol.py` 扫描并定时检测国内直连可用IP，结合实测速率自动排序，主程序每15秒热重载节点列表无需重启

---

## 实测表现

测试环境：国内普通宽带直连（无代理）、2 vCPU绑核、`GOMEMLIMIT=64MiB`，全量 `SHA-256` 校验一致

| 测试项 | 实测结果 |
| --- | --- |
| 16 MiB 小文件 | 约 `2.05 s` |
| 64 MiB 中文件 | 约 `2.34 s`（`~230 Mbps`） |
| 2.00 GiB 大文件 | `16.8 ~ 17.5 s`（均速 `984 ~ 1,023 Mbps` / `117 ~ 122 MiB/s`，后段稳态可达 `1,100+ Mbps`） |
| 起步爬坡 | `1 MiB` 约 `0.5 ~ 0.7 s`，`24 MiB` 约 `1.1 ~ 1.5 s` |
| 资源与放大 | CPU 约 `2.6 ~ 2.7 CPU·s/GiB`，进程峰值内存 `52 ~ 58 MiB`，流量放大 `1.02× ~ 1.03×` |

---

## 部署方式

### 1. 编译

```bash
git clone https://github.com/dahetaoa/gdrive-boost.git
cd gdrive-boost
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o gdrive-boost .
```

### 2. 安装与启动（systemd）

```bash
install -m 755 gdrive-boost /usr/local/bin/gdrive-boost
install -m 755 scripts/gdrive-patrol.py /usr/local/bin/gdrive-patrol
mkdir -p /etc/gdrive-boost /var/cache/gdrive-boost
cp ip-lists/*.txt /etc/gdrive-boost/
cp deploy/99-z-gdrive-udp-boost.conf /etc/sysctl.d/ && sysctl --system

# 编辑服务文件，替换 YOUR_OPENLIST_API_TOKEN 后启动
cp deploy/gdrive-boost.service.example /etc/systemd/system/gdrive-boost.service
cp deploy/gdrive-patrol.service deploy/gdrive-patrol.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now gdrive-boost gdrive-patrol.timer
```

### 3. OpenList配置与直连分流

1. 在OpenList中打开GoogleDrive存储配置：
   - `down_proxy_url` 设为 `http://<主机IP>:5249`
   - `webdav_policy` 设为 `use_proxy_url`
2. **国内直连提示**：如果路由器或宿主机存在透明代理，务必将 `ip-lists/` 中的Google/GCP直连IP段以及IPv6流量加入直连放行规则，避免流量误走代理

### 4. 手动扫描与巡检直连IP

定时任务默认每日两次自动巡检，也可按当前宽带线路手动重新扫描：

```bash
python3 scripts/gdrive-patrol.py
python3 scripts/gdrive-patrol.py --scan-v4 -o /etc/gdrive-boost/direct-h3-v4.txt
python3 scripts/gdrive-patrol.py --scan-v6 -o /etc/gdrive-boost/direct-h3-v6.txt
```

---

## 常用参数与监控接口

### 常用参数

| 参数 / 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `-listen` | `:5249` | 服务监听地址 |
| `-openlist-api` | `http://127.0.0.1:5244` | 本地OpenList API地址 |
| `-openlist-token` / `OPENLIST_TOKEN` | — | OpenList API令牌 |
| `-tcp-file` | `/etc/gdrive-boost/direct-ips.txt` | 亚太GCP IPv4 TCP直连节点列表 |
| `-h3v4-file` | `/etc/gdrive-boost/direct-h3-v4.txt` | Google IPv4 HTTP/3直连节点列表 |
| `-h3v6-file` | `/etc/gdrive-boost/direct-h3-v6.txt` | Google IPv6 HTTP/3直连节点列表 |
| `-spool-dir` | `/var/cache/gdrive-boost` | 深窗口 `O_DIRECT` 临时缓存目录 |
| `-perf-log` | `true` | 开启每次下载从发起到完成的逐秒性能日志记录 |
| `-perf-log-dir` | `/var/log/gdrive-boost` | 性能日志 JSONL 落盘目录（留空则仅保留内存与终端输出） |
| `-perf-log-interval` | `1s` | 逐秒采样周期（默认 `1s`，支持下调至 `100ms` 做细粒度调优） |
| `-perf-log-stdout` | `true` | 下载期间每秒向标准输出打印一行精简实时速度与开销日志 |
| `-perf-log-max-mb` / `-perf-log-max-files` | `256` / `30` | 性能日志总磁盘上限（MiB）与最多保留文件数，自动轮转清理 |

### 监控接口与客户端说明

- `GET /healthz` — 存活检测
- `GET /stats` — 查看各直连节点的延迟、实测速率、连接复用率与成功/失败统计
- `GET /metrics` — 查看最近20次下载统计（含峰值内存、CPU消耗与HTTP/3流量占比，可通过响应头 `X-Download-ID` 对应）
- `GET /perf` — 查看当前活跃与最近下载的完整性能日志概览（支持 `?limit=N&include_samples=1`）
- `GET /perf/latest` / `GET /perf/<download_id>` — 获取单次下载从发起到完成的完整性能报告，包含每一秒的速度/各轨速率/缓冲窗口/CPU/RSS/GC/协程/磁盘IO时序、爬坡里程碑、分轨道与分IP明细及关键调度事件；同步实时流式写入 `<perf-log-dir>/perf-YYYY-MM-DD.jsonl`（每行一条 `start` / `tick` / `summary` 记录）
- **WebDAV客户端**：Infuse、VidHub、Kodi、PotPlayer、VLC、rclone、RaiDrive等跟随302的客户端可直接使用；`rclone mount` 建议参数 `--vfs-cache-mode full --vfs-read-chunk-size 64M --vfs-read-chunk-streams 0`

---

## 目录结构

```text
.
├── main.go                          # 服务端入口、节点连接池、共享UDP传输与HTTP处理
├── session.go                       # 并发下载调度、两级缓存与慢流切换
├── perflog.go                       # 逐秒下载性能日志记录模块、JSONL异步落盘与/perf查询接口
├── perflog_linux.go / perflog_other.go # Linux进程CPU/RSS/Shmem/IO/FD采集与非Linux回退
├── spool_linux.go / spool_other.go  # Linux memfd零拷贝与非Linux回退
├── main_test.go / perflog_test.go   # 竞态单元测试与逐秒性能日志端到端测试
├── go.mod / go.sum                  # Go依赖
├── scripts/
│   └── gdrive-patrol.py             # 国内直连节点巡检排序与HTTP/3扫描脚本
├── ip-lists/
│   ├── direct-ips.txt               # 亚太GCP TCPv4直连节点
│   ├── direct-h3-v4.txt             # Google IPv4 HTTP/3直连节点
│   └── direct-h3-v6.txt             # Google IPv6 HTTP/3直连节点
└── deploy/
    ├── gdrive-boost.service.example # systemd服务模板
    ├── gdrive-patrol.service        # 节点巡检服务
    ├── gdrive-patrol.timer          # 每日定时巡检任务
    └── 99-z-gdrive-udp-boost.conf   # Linux UDP/QUIC缓冲sysctl配置
```
