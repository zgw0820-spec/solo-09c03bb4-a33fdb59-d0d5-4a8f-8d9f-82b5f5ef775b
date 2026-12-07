# h2-manifest-prefetch

本地 HTTP/2（h2c 明文 prior-knowledge）演示：**构建机在工具链清单尚未定版时，
先按 HTTP/2 `103 Early Hints` 的 `Link` 提示在同一条连接上预取两个候选制品；
清单到达后命中就直接核验交付、换件就续读/改道、暂存占满也不阻塞同连接普通下载；
清单失败则取消全部预取并清空暂存。**

项目在原 `h2-bandwidth-shifter`（同连接加权轮询调度器 + PRIORITY/暂停演示）
基础上新增清单预取协议，原调度器、`app/demo_client.py` 与全部既有单测保留并继续通过。

- 纯 Python 3.11 + [hyper-h2](https://python-hyper.org/projects/h2/)（无 Web 框架）
- 明文 HTTP/2，asyncio TCP；一个 TCP 连接一个 `H2ConnectionHandler`
- `GET /manifest`：先回 **`103 Early Hints` + 两条同源 `Link: </artifact?candidate=...>; rel=preload`**，
  延迟后回最终 **`200` JSON（选定地址 + 真实 SHA-256）**；`mode=fail` 时最终回 `500`
- 演示客户端在收到 103 的**同一连接**上立即预取 1~2 件；预取暂存总量受可配置上限约束，
  占满后对预取流做流控背压，同连接普通下载继续推进
- 选中件已取全 → 直接核验；仍在取 → 同流续读；未选中 → `RST_STREAM(CANCEL)` + 丢弃暂存；
  没有可用预取 → 按正式清单地址在同连接新开下载
- 制品**取全且 SHA-256 通过后才落盘交付**；清单失败 → 取消所有预取、清空暂存
- Docker Compose 一键起服务并顺序跑 **预取命中 / 清单换件 / 暂存占满并行下载** 三个演示
  （外加一个清单失败清理演示）

## 目录结构

```
app/
  manifest.py           纯逻辑：候选制品目录与真实 SHA-256、清单剧本、
                        Link 头解析、StagingStore 可配置暂存上限（可独立单测）
  config.py             全部可调参数（环境变量覆盖）
  scheduler.py          纯逻辑的按轮加权调度器（不依赖 h2，原封保留）
  server.py             h2c 服务器：/manifest(103+延迟最终响应)、/artifact 候选、
                        每连接加权轮询发送、流控窗口边界防护
  prefetch_client.py    新演示客户端：同连接 103→预取→暂存配额→选择/续读/取消/
                        正式地址兜底→SHA-256 核验→落盘；四种 mode + 机器可读 JSON 报告
  demo_client.py        原加权调权 + 暂停/补窗演示客户端（保留可跑）
  healthcheck.py        容器健康检查：h2c prior-knowledge GET /healthz
  test_manifest.py      新纯逻辑单测（16 个）
  test_scheduler.py     调度器单测（10 个，原封保留）
scripts/selftest.sh     一键自测：单测 + 起服务 + 全场景 E2E 断言 + 旧演示回归
Dockerfile
docker-compose.yml      h2-bandwidth-server（长驻）+ prefetch-demo（一次性演示）
requirements.txt        h2==4.4.1
delivered/              Compose 演示把核验后的文件与 report.json 写到这里（挂载卷）
```

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build h2-bandwidth-server   # 终端 1：启动 API 服务（健康检查通过后就绪）

# 终端 2：在同一 compose 网络里跑全部四个场景（三个指定演示 + 失败清理）
docker compose run --rm prefetch-demo
```

`prefetch-demo` 服务依赖 `h2-bandwidth-server` 的 `service_healthy`，命令等价于：

```
python -m app.prefetch_client --mode all \
  --host h2-bandwidth-server --port 8080 \
  --out-dir /srv/delivered --report-json /srv/delivered/report.json
```

核验通过的制品与 `report.json` 会出现在宿主机 `./delivered/`（卷挂载）。
也可以只起演示容器（会自动带上依赖的服务）：`docker compose up --build prefetch-demo`。

单独跑某个演示 / 调参：

```bash
docker compose run --rm prefetch-demo \
  python -m app.prefetch_client --mode hit            --host h2-bandwidth-server
docker compose run --rm prefetch-demo \
  python -m app.prefetch_client --mode switch        --host h2-bandwidth-server
docker compose run --rm prefetch-demo \
  python -m app.prefetch_client --mode staged-full \
    --stage-full-max 32768 --normal-size 131072      --host h2-bandwidth-server
docker compose run --rm prefetch-demo \
  python -m app.prefetch_client --mode fail          --host h2-bandwidth-server
```

原加权调度演示仍可运行（先让服务在跑）：

```bash
docker compose run --rm h2-bandwidth-server \
  python -m app.demo_client --host h2-bandwidth-server --port 8080
```

> 本仓库的构建沙箱里没有 docker 二进制 / daemon / socket，因此 Compose 本身未在
> 该沙箱内实际执行；但 compose YAML 已用 PyYAML 解析校验，且容器入口的同一条
> Python 命令已在本机用 `h2==4.4.1`（与 requirements 相同版本）完整跑通，见
> 文末“自测记录”。

### 不用 Docker（本机 Python 3.11）

```bash
pip install -r requirements.txt
python3 -m app.server                       # 终端 1：默认 0.0.0.0:8080
python3 -m app.prefetch_client --mode all   # 终端 2：默认连 127.0.0.1:8080
python3 -m unittest app.test_manifest app.test_scheduler -v
bash scripts/selftest.sh                    # 单测 + E2E + 旧演示回归（自带临时端口/目录）
```

## HTTP API

| 路径 | 说明 |
| --- | --- |
| `GET /manifest?mode=hit` | 清单 API。立即回 `103` + 两条 `Link`；延迟后回最终清单 |
| `GET /manifest?mode=switch` | 同上；最终选定 `beta`（用于“清单换件/无预取兜底”） |
| `GET /manifest?mode=staged-full` | 同上；最终选定 `beta`，延迟更长以便观察占满并行 |
| `GET /manifest?mode=fail` | 103 后最终回 `500 {"status":"failed",...}`（失败清理） |
| `GET /artifact?candidate=alpha` | 候选制品 α：默认 96 KiB，确定性环字节（shift=11） |
| `GET /artifact?candidate=beta`  | 候选制品 β：默认 192 KiB，确定性环字节（shift=47） |
| `GET /artifact?size=<字节>` | 原确定性环模式（0..255 循环）制品，默认/上限见配置 |
| `GET /healthz` | h2 下返回 `200 ok`（Compose 健康检查使用） |
| `GET /` | 文本用法说明 |

103 响应头示例（同一 HEADERS 块）：

```http
:status: 103
link: </artifact?candidate=alpha>; rel=preload; as=fetch; data-candidate="alpha"
link: </artifact?candidate=beta>; rel=preload; as=fetch; data-candidate="beta"
x-manifest-id: mf-hit-0001
```

最终清单（`200 application/json`）：

```json
{
  "manifest_id": "mf-hit-0001",
  "mode": "hit",
  "status": "final",
  "selected": {
    "key": "alpha",
    "url": "/artifact?candidate=alpha",
    "size": 98304,
    "sha256": "72c9516c071824669adb7b6dc59d5298049b9e9707ec9aa531c212e6f42af88e"
  },
  "candidates": [ { "key": "alpha", "url": "...", "size": 98304, "sha256": "..." },
                  { "key": "beta",  "url": "...", "size": 196608, "sha256": "..." } ]
}
```

两个 `Link` 与最终 `selected.url` 都是**同源绝对路径**（`/artifact?...`），
客户端按 `host:port` 直接作为 `:path` 打开，不跨源。默认尺寸下两个摘要分别为
`72c9516c…f88e`（alpha）与 `9564e8c3…d2aaa`（beta）；用环境变量改尺寸后摘要会
随内容重新计算，以清单返回值为准。

## 三个指定演示各自验证什么

`--mode all` 每个场景使用**一条全新的 h2c 连接**，场景内部的清单流、预取流、
普通下载流全部复用该连接。客户端结尾打印每个检查项 `[ok]/[BAD]` 与总表，
任一检查失败进程退出码为 1，并写 `--report-json`。

### 1. 预取命中 `hit`

- 收到 103 → 同连接开 **2** 条预取流（stream 3/5）拉 alpha+beta；
- 默认剧本下两件在清单延迟（1.2s）内已取全（日志 `[prefetch ready]`，
  摘要前缀与清单一致）；
- 清单选定 **alpha** → 判定 `resolution=staged-complete`，**直接用暂存缓冲做
  SHA-256 核验**，通过后原子落盘 `alpha-<sha16>.bin`；
- 未选中的 beta 丢弃暂存（若流仍开着则发 `RST_STREAM(CANCEL)`；已正常结束则只清缓冲）。

实测报告：`hit PASS resolution=staged-complete`，落盘文件
`sha256sum` 与清单完全一致。

### 2. 清单换件 `switch`

- 客户端按 `--prefetch-count` 只预取**第一件**提示（alpha），演示“预取一件”；
- 正式清单把选择换到 **beta**；beta 没有对应的可用预取槽 →
  `resolution=formal-download`：在**同一连接**上新开 stream 5 请求清单里的正式
  地址 `/artifact?candidate=beta`；
- alpha 预取被取消并丢弃暂存；beta 正式下载取全、SHA-256 核验通过后交付
  `beta-9564e8c3….bin`。

这一路径同时覆盖需求中的“选中的制品若还在预取就继续读”的对照面与
“没有可用预取就按正式地址下载”。

### 3. 暂存占满时的并行下载 `staged-full`

- 该场景把暂存上限收紧到 `--stage-full-max`（默认 48 KiB）；两件预取共享
  `StagingStore`，准入字节严格不超过上限——实测 `peak=49152 cap=49152`
  （alpha/beta 各准入 24576 B）；
- 配额用尽后，预取流收到的后续字节进入每槽有序 `parked`  backlog 且**不再 ack**，
  h2 流控窗口耗尽，服务器调度日志出现 `window_blocked=[3, 5]`，其本轮份额在同轮
  重新分给其他可发流；
- 客户端在检测到占满后才在**同一连接**打开普通下载
  `GET /artifact?size=131072`（不占预取配额、每块立即 ack）。实测该普通流
  131072 B、15 个 DATA 帧、约 0.17s 完成，环校验和 `ring_checksum_ok=true`；
  同期进度日志里两条预取流字节数冻结（各有 16384 B parked）；
- 清单（延迟 3s）选定 **beta** → `resolution=continue-reading`：提交选中件配额
  （选中件不再受“清单前上限”约束）、取消 alpha（实测发出 `RST_STREAM`，
  报告 `resets_sent=[3]`，服务器日志 `stream 3 reset by peer (8)`）并释放其暂存；
  泵出 beta 的 parked 并在原流上继续读到 196608 B，摘要核验通过后交付。

### 4. 清单失败清理 `fail`（需求要求，附带演示）

- 103 + 两件预取发出后，清单流最终收到 `500`；
- 客户端走失败分支：对所有预取槽发 `RST_STREAM(CANCEL)`（仍开着的流）、
  `StagingStore.discard_all()` 清空全部暂存与哈希器、不产生任何交付文件，
  报告 `resolution=manifest-failure-cleanup` 且 `cleanup.staging_used_after=0`。
- 时序相关：若预取在 500 到达前已取全，则只做丢弃清理（实测默认 0.3s 延迟下
  丢弃 294912 B、0 个 RST）；把 `MANIFEST_DELAY_FAIL` 调到 0.05s 的对照运行中
  两件都在途，实测发出 **2 个 RST**（`resets_sent=[3,5]`），服务器均记录
  `stream N reset by peer (8)`。两种分支都有自动化断言覆盖。

## 关键实现语义（与需求逐条对应）

1. **103 + Link 两个同源地址。** 服务器在 `/manifest` 请求处理中立即
   `send_headers(:status=103, link×2, x-manifest-id)` 并随读循环 flush；
   延迟任务 `_finalize_manifest` 在连接锁内发最终响应。h2 客户端以
   `InformationalResponseReceived` 收到 103，`manifest.parse_link_headers`
   兼容多个独立 `link` 头字段与单字段逗号分隔、字节/字符串头名。
2. **同一连接预取一件或两件。** 客户端在 103 事件里解析提示后，用同一
   `H2Connection` 分配奇数流 ID 发 GET。每个场景的预取件数由
   `mode_configs` 中的 `ModeConfig.prefetch_count` 决定：`hit` /
   `staged-full` / `fail` 预取 2 件，`switch` 只预取第 1 件（用来演示换件后
   无可用预取、改走正式地址）。
3. **暂存总量可配置上限 + 普通下载不被阻塞。** `StagingStore(max_bytes)`
   是纯逻辑、带单测的硬配额：未提交键的 `used` 永不超过 `max_bytes`；
   `admit_chunk` 按流顺序把一个 DATA 块切成“可准入前缀 + 未准入后缀”，
   前缀进入装配缓冲与 SHA-256 并 ack，后缀留在有序 backlog 且不 ack，
   形成标准流控背压。普通/正式下载走无配额直收路径并逐块 ack。服务器侧
   原有加权轮询器把窗口阻塞流的份额同轮 re-gift，保证普通流继续推进。
4. **选中件续读 / 取全直核。** 选择按清单 `selected.url`（并以 candidate key
   兜底）匹配预取槽；已 `complete` 则直接核验；否则 `store.commit(key)`
   解除该件的清单前配额约束、泵出 backlog 并等待 `done`，期间继续处理同流 DATA。
5. **取消未选中 + 丢弃暂存。** `cancel_slot` 对仍 `open` 的槽发
   `RST_STREAM(CANCEL)`（h2 状态异常时安全忽略），随后 `store.discard(key)`、
   清空 `buf/parked/hasher` 并置 done。
6. **无可用预取走正式地址。** switch 场景即此路径：用清单里的 `selected.url`
   在同连接开新 `PlainDownload`，按清单 `size/sha256` 校验。
7. **取全 + 摘要通过才交付。** `deliver_verified` 先算 `sha256` 比对清单，
   失败则不写文件并把场景判 FAIL；通过后写临时文件再 `os.replace` 原子落盘到
   `--out-dir`（默认 `delivered/`）。
8. **清单失败取消全部并清暂存。** 500 / 非 200 / JSON 解析失败 / 等待超时 /
   连接断开都会进入 `cancel_all_prefetches`，返回取消槽数、RST 数与释放字节数，
   报告 JSON 记录 `cleanup`。
9. **服务器健壮性（自测中发现并修复）。** 初版轮询用
   `inbound_flow_control_window`（接收方向，GET 下恒为 65535）做轮预算上限，
   且每流窗口快照把共享的连接发送窗口当成各流独立预算；在 48 KiB 紧配额制造的
   窗口边界下出现过 1 字节越界（`FlowControlError: Cannot send 5461 … window
   is 5460`），异常杀掉了整条连接。修复：轮预算改用 h2 权威的
   `outbound_flow_control_window`；每帧发送前再用
   `local_flow_control_window(sid)` 夹紧，窗口不足时把未发字节回补
   `st.remaining` 延到下一轮（字节账不丢）；`END_STREAM` 改按
   `offset+n==size` 判定；轮循环兜底捕获异常，单轮失败不再拖垮连接。
   修复后 `scripts/selftest.sh` 连续多轮全绿、服务器日志零 Traceback。

## 配置（环境变量 / 客户端参数）

服务器与 Compose：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `H2_HOST` / `H2_PORT` | `0.0.0.0` / `8080` | 监听地址 |
| `H2_ROUND_BUDGET` | `5000` | 每连接每轮共享 DATA 字节额度（Compose 设 32768） |
| `H2_ROUND_INTERVAL` | `0.1` | 轮询兜底间隔秒（WINDOW_UPDATE 等事件会即时唤醒） |
| `H2_MAX_FRAME_PAYLOAD` | `16384` | 单 DATA 帧最大 payload |
| `H2_DEFAULT_ARTIFACT_SIZE` | `200000` | `/artifact?size=` 默认大小 |
| `H2_MAX_ARTIFACT_SIZE` | `10000000` | 普通制品大小上限 |
| `ALPHA_ARTIFACT_SIZE` | `98304` | 候选 α 字节数（改后 SHA-256 随之变化） |
| `BETA_ARTIFACT_SIZE` | `196608` | 候选 β 字节数 |
| `NORMAL_ARTIFACT_SIZE` | `131072` | staged-full 普通下载大小 |
| `MANIFEST_DELAY_HIT` | `1.2` | hit 剧本 103→最终清单延迟秒 |
| `MANIFEST_DELAY_SWITCH` | `1.2` | switch 延迟 |
| `MANIFEST_DELAY_STAGED_FULL` | `3.0` | staged-full 延迟（留给并行下载演示） |
| `MANIFEST_DELAY_FAIL` | `0.6` | fail 延迟（Compose 设 0.3；想稳定看到在途 RST 可设 0.05） |
| `PREFETCH_STAGE_MAX_BYTES` | `2097152` | 客户端预取暂存总上限（hit/switch/fail 默认用） |
| `PREFETCH_STAGE_FULL_MAX_BYTES` | `49152` | staged-full 专用紧上限 |
| `PREFETCH_INITIAL_WINDOW` | `16384` | 客户端 SETTINGS_INITIAL_WINDOW_SIZE |
| `DELIVERY_DIR` | `delivered` | 服务端进程视角的交付目录（客户端 `--out-dir` 优先） |

`app.prefetch_client` 命令行参数：`--host --port --mode {all,hit,switch,staged-full,fail}`
`--stage-max --stage-full-max --normal-size --initial-window --out-dir --report-json`
`--manifest-timeout --report-interval -v`。

## 自测记录（本仓库实际执行）

环境：Linux + Python 3.11.2；沙箱无 pip/docker，已把 `h2==4.4.1` 及其依赖
`hpack 4.2.0`、`hyperframe 6.1.0` 的官方 wheel 解包到临时目录，用
`PYTHONPATH` 运行（与 `requirements.txt` 钉的版本一致；容器内由 pip 正常安装）。

- `python3 -m py_compile app/*.py`：全部通过。
- `python3 -m unittest app.test_manifest app.test_scheduler`：**26/26 通过**
  （新增 16 个覆盖目录摘要一致性、环内容、Link 解析、StagingStore 硬上限/
  切分保序/commit 放行/discard 释放/失败清空；原 10 个调度器测试原样通过）。
- 原生启动 `app.server`（多组 env：Compose 同款 32768/0.05 与自测 16384/0.05、
  不同清单延迟），运行 `app.prefetch_client --mode all` 多轮：
  - 四个场景全部 `PASS`，进程退出码 0，`report.json` 中 `all_passed=true`；
  - hit=`staged-complete` 直接核验交付；switch=`formal-download` 同连接兜底；
    staged-full=`continue-reading`，cap 峰值精确等于 49152、普通流校验通过、
    未选中 alpha 收到 RST（`resets_sent=[3]`）；fail 清理 `used_after=0`；
  - 交付文件 `sha256sum` 与清单逐字节一致：
    `alpha-72c9516c07182466….bin` = `72c9516c…f88e`，
    `beta-9564e8c37126bbf6….bin` = `9564e8c3…d2aaa`。
- 失败在途对照：`MANIFEST_DELAY_FAIL=0.05` 单独跑 fail，客户端发出 2 个 RST、
  服务器日志两条 `stream N reset by peer (8)`、无交付文件。
- 旧演示回归：用默认参数跑 `app.demo_client`（600 KB×3、boost/pause/resume
  默认时间线），三流均 600000 B、integrity `ok`；服务器日志确认
  `PRIORITY stream 3: weight 16 -> 128` 生效、暂停流 `window_blocked=[5]`
  份额 re-gift、恢复后追平。
- `bash scripts/selftest.sh`：完整脚本（单测→起临时端口服务→`--mode all`
  JSON 断言→3 MB 旧演示回归）连续运行多轮均 `SELFTEST OK`；期间首轮暴露的
  FlowControlError 连接崩溃已修复并在后续轮次验证服务器日志 0 Traceback。
- `docker-compose.yml` 经 PyYAML 解析，两个服务、健康检查、`depends_on
  service_healthy`、锚点环境变量合并、卷挂载与 demo 命令均校验通过。

## 已知边界 / 未完成事项

- **未能在本沙箱实际执行 `docker compose up/build/run`**：环境没有
  `docker`/`podman` 二进制、没有 `/var/run/docker.sock`、也无 sudo/root。
  Compose 路径只做了 YAML 校验，并用与容器内完全相同的模块入口和 h2 版本在
  宿主机原生验证；Docker 构建（`pip install -r requirements.txt`）与
  Compose 编排需在有 Docker 的环境由使用者执行一次确认。
- 明文 h2c、单进程 asyncio、确定性内存制品；没有 TLS、鉴权、多副本、落盘
  制品仓库或真实工具链内容；“制品”是带真实 SHA-256 的确定性环字节。
- 预取暂存在客户端内存中；硬上限约束的是**已准入装配缓冲**总量，另有每个流
  至多约一个流控窗口（默认 16 KiB）的已收未准入 `parked` 反压队列
  （演示中实测每槽峰值 16384 B），这是流控背压的在途数据，不是已暂存正文。
- 四个场景各自新建连接；需求强调的“同一连接”在每个场景内部成立
  （清单 + 1~2 预取 + 普通下载/正式下载同连接复用）。
- 未做 git commit（按约定仅在用户要求时提交）；工作区保留全部改动供核对。

## 附：原加权轮询调度语义（保留）

`app/scheduler.py::plan_round` 每轮按可发流权重分配共享 `ROUND_BUDGET`，
亚字节零头跨轮结算；PRIORITY 调权下一轮生效；流窗口受限的份额同轮
re-gift 给其他流、补窗后不追补；发送再受 h2 连接/流窗口约束。
详见 `app/test_scheduler.py` 与服务器 `round N: grants={...} window_blocked=...`
日志。原 `app/demo_client.py` 的三流下调权/暂停/补窗演示用法见其
`--help`（`--size --window --boost-at --pause-at --resume-at --high-weight`）。
