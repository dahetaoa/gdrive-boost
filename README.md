# gdrive-boost

简体中文 | [English](README.en.md)

面向 OpenList 的 Google Drive 国内免代理直连加速服务，不走任何代理即可跑满千兆宽带

Google Drive 官方接口（`www.googleapis.com`）不对单连接限速，但在中国大陆普通国际出口线路上，单条连接受跨境延迟和拥塞影响通常只有 `1 ~ 3 MiB/s`。

`gdrive-boost` 部署在 OpenList 同机或同局域网主机，采用进程级确定性单协程状态机调度（`v10.3`），通过多条国内直连 HTTP/3（QUIC）与亚太 GCP HTTP/2（TCP）节点并发拉取 `Range` 分片，在稀疏内存文件（`sparse-memfd` + `sendfile` + `FALLOC_FL_PUNCH_HOLE`）中零落盘按序重组输出，在不经过任何代理的前提下跑满千兆下载带宽，同时彻底解决多任务并发触发 Google `403 rateLimitExceeded` 掉速断流的问题。

**适用对象**

- **OpenList / WebDAV 用户** — 配置为 GoogleDrive 存储的 `down_proxy_url`，支持网页直接下载以及 Infuse、VidHub、Kodi、PotPlayer、VLC、rclone 等 302 播放与挂载客户端
- **NAS / 软路由 / 小内存主机** — 纯内存零磁盘写入（不磨损 SSD），空闲内存仅 `~30 MiB`；在 `<= 512 MiB` 小内存容器/VPS 下自动检测物理与 cgroup 限额缩容运行

---

## 核心特性（v10.3）

- **全天候弹性双轨并发与秒开起步**：
  - 起步阶段：TCP 从 `0` 偏移无死角铺底，同时由预热 HTTP/3 双轨异 IP 对首片发起 `64 KiB` 微块赛跑冲刺，首字节稳定在 **`370 ~ 430 ms`**；
  - 稳态自适应：线路充裕时由 HTTP/2 长流低耗巡航；晚高峰单连接受限时自动唤醒预热 HTTP/3 池补充稳态并发，持续极慢的复用 TCP 五元组自动零配额换源端口重拨绕开劣质路由；全部请求严格校验 `www.googleapis.com` TLS 证书。
- **全局 60 秒窗口配额闭环治理（多并发零 403）**：
  - 精确对齐 Google Drive 固定 60 秒查询成本窗口模型（进程级 `requestBudget` 硬顶 `1,350 次/60s`，持续 `20 次/s`、突发 `150`），按每条连接实测速率动态伸缩分片时长；高水位自动关停批量预取同时保留唯一队首紧急救援权，四并发满载压测 **0 次 403、100% 完整交付**。
- **纯内存零落盘与背压自适应**：
  - 基于 Linux `memfd_create` + `sendfile` 内核零拷贝发送，每发完 `2 MiB` 立即通过 `FALLOC_FL_PUNCH_HOLE` 归还物理内存页，下载 100 GiB 原盘也不写一字节磁盘且内存恒定；非末段请求自动扩展 `128 KiB TailPad` 限时排空消除分片尾停顿；支持客户端限速背压感知与 `8 秒` 静默去抖物理内存回收。
- **无缝衔接 OpenList 与无感换链**：
  - 完整支持 `GET` / `HEAD` / `Range` / `If-Range` 与跨分片强 `ETag` 一致性校验；内置活跃期轻量保活（20 分钟无访问自动休眠）与 `401` 凭据过期在途 `206` 流免死无感换链，长时大文件跨小时下载零断流；节点实测速率持久化至 `node-memory.json` 跨重启生效。

---

## 实测表现

测试环境：中国大陆普通宽带直连（无代理），`GOMEMLIMIT=144MiB`，全量 `SHA-256` 逐字节校验通过：

| 测试场景 | 实测结果（v10.3） |
| --- | --- |
| **起步响应（暖态）** | 首字节 **`372 ~ 438 ms`**，`16 MiB` 约 **`0.74 ~ 0.92 s`**，`64 MiB` 约 **`1.17 ~ 1.42 s`** |
| **1 GiB 偏移拖动 Seek（256 MiB）** | 首字节 **`~398 ms`**，均速 **`50 ~ 80 MiB/s`**（随早晚时段波动） |
| **单流 2.00 GiB 完整下载** | 全程均速 **`111 ~ 128 MiB/s`**（`930 ~ 1,072 Mbps`，稳态 **`125 ~ 140 MiB/s`**），服务端稳态 100ms 零桶 **`0.0% ~ 0.9%`** |
| **四并发 2.00 GiB（合 8 GiB）** | 聚合均速 **`124 ~ 138 MiB/s`**，4/4 `SHA-256` 全过，**`0` 次 403**（60s 请求峰值 `1,130 ~ 1,297 <= 1,350`） |
| **资源开销与限速比** | 磁盘写入 **`0 B`**，CPU 约 **`4.0 ~ 5.9 CPU·s/GiB`**，四并发/单流峰值 RSS **`68 ~ 155 MiB`**，空闲 8s 自动回落至 **`~27 ~ 34 MiB`**；10 MiB/s 持续限速多读比 **`1.08× ~ 1.27×`**；256 MiB `MemoryMax` 无 swap 容器压测 **0 OOM** |

---

## 部署方式

### 1. 编译

需要 Go `1.22+`：

```bash
git clone https://github.com/dahetaoa/gdrive-boost.git
cd gdrive-boost
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o gdrive-boost .
```

### 2. 安装与启动（systemd）

```bash
install -m 755 gdrive-boost /usr/local/bin/gdrive-boost
install -m 755 scripts/gdrive-patrol.py /usr/local/bin/gdrive-patrol
mkdir -p /etc/gdrive-boost /var/lib/gdrive-boost /var/log/gdrive-boost
cp ip-lists/*.txt /etc/gdrive-boost/
cp deploy/99-z-gdrive-udp-boost.conf /etc/sysctl.d/ && sysctl --system

# 写入 OpenList API 令牌（权限 600）
printf 'OPENLIST_TOKEN=你的_OPENLIST_API_TOKEN\n' > /etc/gdrive-boost/openlist.env
chmod 600 /etc/gdrive-boost/openlist.env

cp deploy/gdrive-boost.service.example /etc/systemd/system/gdrive-boost.service
cp deploy/gdrive-patrol.service deploy/gdrive-patrol.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now gdrive-boost gdrive-patrol.timer
```

### 3. OpenList 配置与直连分流

1. 在 OpenList 中打开 GoogleDrive 存储设置：
   - `down_proxy_url` 设为 `http://<主机IP>:5249`
   - `webdav_policy` 设为 `use_proxy_url`
2. **国内直连提示**：如果路由器或宿主机运行透明代理，请务必将 `ip-lists/` 中的 Google / GCP 直连 IP 段以及 IPv6 流量加入直连绕行（bypass）规则，避免流量误走代理。

### 4. 手动扫描与巡检直连 IP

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
| `-openlist-api` | `http://127.0.0.1:5244` | 本地 OpenList API 地址 |
| `-openlist-token` / `OPENLIST_TOKEN` | — | OpenList API 令牌（推荐通过 `/etc/gdrive-boost/openlist.env` 传入） |
| `-tcp-file` | `/etc/gdrive-boost/direct-ips.txt` | 亚太 GCP IPv4 TCP 直连节点列表 |
| `-h3v4-file` / `-h3v6-file` | `/etc/gdrive-boost/direct-h3-v4.txt` / `v6.txt` | Google IPv4 / IPv6 HTTP/3 直连节点列表 |
| `-req-rate` / `-req-burst` | `20` / `150` | 全局持续 Drive 请求速率（次/秒）与突发信用上限（受 1,350/60s 硬顶保护） |
| `-h3-warm-kib` / `-h3-warm-seconds` | `512` / `300` | 空闲 H3 公共 Discovery 预热字节数（KiB）与末次下载后持续秒数（`0` 关闭，`-1` 常开） |
| `-node-memory` | `/var/lib/gdrive-boost/node-memory.json` | 节点实测速率记忆持久化路径（留空禁用） |
| `-window-mb` | `1536` | 单会话最大逻辑调度前瞻窗口（MiB） |
| `-resident-mb` / `-global-resident-mb` | `0`（自动 `768` / `1024`，小内存机自动缩放） | 单会话与全局 `memfd` 物理块驻留上限（MiB） |
| `-max-slots` / `-spec-slots` | `112` / `24` | 全局活跃上游请求槽上限与投机/救援槽上限 |
| `-perf-log` / `-perf-log-dir` | `true` / `/var/log/gdrive-boost` | 开启逐秒性能日志并流式写入 JSONL（目录留空仅内存/终端） |
| `-perf-log-interval` / `-perf-log-stdout` | `1s` / `true` | 遥测采样间隔与标准输出每秒精简速率打印 |
| `-perf-log-max-mb` / `-perf-log-max-files` | `256` / `30` | 性能日志总磁盘配额（MiB）与保留文件数上限 |

### 监控接口与客户端说明

- `GET /healthz` — 存活检测
- `GET /stats` — 查看当前版本、活跃下载数、`spool` 模式、60 秒配额窗口高水位（`peak_requests_60s`）及各轨道每个直连节点的 TTFB、实测速率、状态与复用统计
- `GET /metrics` — 查看最近 20 次下载摘要（含速度、首包延迟、峰值内存、CPU 消耗与 HTTP/3 占比，可通过响应头 `X-Download-ID` 对应）
- `GET /perf` — 查看活跃与近期下载的性能报告列表（支持 `?limit=N&include_samples=1`）
- `GET /perf/latest` / `GET /perf/<download_id>` — 获取单次下载从发起到完成的完整逐秒时序报告（速度、各轨流量、窗口/驻留、CPU/RSS/GC/FD、爬坡里程碑、分节点统计与调度事件）
- **WebDAV 客户端**：Infuse、VidHub、Kodi、PotPlayer、VLC、rclone、RaiDrive 等跟随 302 的客户端可直接使用；`rclone mount` 建议参数 `--vfs-cache-mode full --vfs-read-chunk-size 64M --vfs-read-chunk-streams 0`

---

## 目录结构

```text
.
├── main.go                             # 入口、配置解析、自适应内存阈值与热重载循环
├── scheduler.go / runtime_scheduler.go # 确定性单协程状态机 Step(state, event)->effects 与运行时执行器
├── opening.go / ranges.go / rescue.go  # 双轨首波冲刺、按速动态分片、读许可流控与慢片救援/切分
├── request_budget.go                   # 全局 60 秒滑窗配额预算器与多级优先级门控
├── attempt.go / lane.go / endpoint.go  # 上游 Range 传输、128KiB TailPad 排空、H2/QUIC 连接池与节点评分
├── download_http.go / openlist.go      # 下游流式交付、8s 空闲回收、OpenList 缓存保活与 401 无感换链
├── spool.go / spool_linux.go           # sparse-memfd / segmented-memfd 零拷贝缓冲与打孔回收
├── perflog.go / perf_throughput.go     # 逐秒性能遥测、100ms 平滑度统计与异步 JSONL 落盘
├── scripts/gdrive-patrol.py            # 国内直连节点巡检排序与 HTTP/3 扫描脚本
├── ip-lists/                           # 亚太 TCPv4 与 Google HTTP/3 IPv4/IPv6 直连节点列表
└── deploy/                             # systemd 服务模板、定时巡检任务与 UDP 缓冲区 sysctl 配置
```
