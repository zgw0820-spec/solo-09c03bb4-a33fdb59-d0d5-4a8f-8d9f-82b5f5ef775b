# h2-bandwidth-shifter

本地 HTTP/2 下载 API，演示**构建机并发拉取制品时，如何临时提高某个在途下载的带宽份额**。

- 纯 Python 3.11 + [hyper-h2](https://python-hyper.org/projects/h2/)（无第三方 Web 框架）
- 明文 HTTP/2（h2c，prior knowledge），asyncio TCP
- 同一连接的所有流（stream）共享一个**可配置的每轮 DATA 字节额度**
- 客户端通过依赖**根节点（stream 0）的 PRIORITY 帧**调整已打开流的权重，**下一轮生效**
- 用 Docker Compose 一键启动，附带可在同一连接里调权 + 暂停单流补窗的演示客户端

## 目录结构

```
app/
  config.py        所有可调参数（环境变量覆盖）
  scheduler.py     纯逻辑的按轮加权调度器（不依赖 h2，可独立单测）
  server.py        h2c 服务器：每连接一个调度循环
  demo_client.py   演示客户端：同连接调权、暂停/补窗、结果统计
  test_scheduler.py 调度器单元测试
Dockerfile
docker-compose.yml
requirements.txt
```

## 快速开始

### Docker Compose

```bash
docker compose up --build
# 另开一个终端
docker compose run --rm h2-bandwidth-server python -m app.demo_client --host host.docker.internal --port 8080
```

> 注：演示客户端与服务器在同一容器镜像内。若在宿主机直接跑客户端，用
> `python3 -m app.demo_client`（需 `pip install -r requirements.txt`）。

### 不用 Docker（本机已有 Python 3.11）

```bash
pip install -r requirements.txt
python3 -m app.server                      # 终端 1：启动服务
python3 -m app.demo_client                 # 终端 2：跑演示
python3 -m unittest app.test_scheduler -v  # 跑调度器单测
```

## HTTP API

| 路径 | 说明 |
| --- | --- |
| `GET /artifact?size=<字节>` | 下载确定性环模式（0..255 循环）制品，默认/上限见配置 |
| `GET /healthz` | 存活检查，返回 `ok` |
| `GET /` | 文本用法说明 |

错误：未知路径 `404`、`size` 非整数或越界 `400`、非 GET `405`。

## 调度语义（与需求逐条对应）

调度器 `app/scheduler.py::plan_round` 每轮被调用一次，输入是当前连接上所有
未完成流及其权重、流控窗口、剩余字节，输出本轮每条流可发的 DATA 字节数。

1. **每轮按可发流的权重分字节。**
   只有「还有 payload、流窗口 > 0、权重 > 0」的流参与。
   每条流获得 `本轮额度 × 自己权重 / 参与流权重和` 的信用（credit）。

2. **除不尽的余量跨轮结算。**
   信用是浮点，每轮只发送其整数部分，亚字节零头留在该流的 `credit` 上，
   下一轮累加后再取整。单测 `test_remainder_carries_across_rounds` 与
   `test_many_rounds_converge_to_weighted_proportion` 验证：任意轮数后
   「已发字节 + 留存零头」严格等于累计额度，不丢字节。

3. **PRIORITY 调权，下轮生效。**
   客户端发 `PRIORITY（depends_on=0 根节点, weight=w）`，服务器在
   `PriorityUpdated` 事件里更新该流权重；正在进行的轮次不变，下一轮
   `plan_round` 才按新权重分配。见服务器日志 `PRIORITY ... effective from
   the next round`。

4. **流窗口受限的份额，本轮分给其他流；补窗后不追补。**
   某流的流控窗口装不下它的整数信用时，用不掉的部分在**同一轮内**按其余
   流权重重新分配（re-gift），该流本轮信用清零、不留欠账。之后
   `WINDOW_UPDATE` 补窗，它只是重新参与后续轮次，按正常权重拿份额，
   **不会**补发停收期间错过的字节。单测
   `test_window_blocked_share_redistributed_same_round` 与
   `test_replenished_window_does_not_retro_pay` 覆盖。

5. **发送仍受连接窗口约束。**
   每轮额度先与 h2 的连接级接收窗口（`inbound_flow_control_window`）取 min，
   再做分配；单帧发送再受 h2 流窗口约束（h2 内部也取连接/流窗口最小值）。
   单测 `test_connection_window_caps_round_budget`、
   `test_zero_connection_window_sends_nothing` 覆盖。

## 演示客户端做了什么

一条 TCP/HTTP/2 连接上并行打开 3 个 GET /artifact 流：

```
t=1.5s  PRIORITY：B 流权重 16 -> 128（依赖根节点），下一轮起 B 拿 8 倍于 A/C 的额度
t=3.5s  暂停 C：停止 ack DATA，其接收窗口逐渐耗尽
t=7.5s  恢复 C：一次 WINDOW_UPDATE 补窗，C 以正常权重份额回归，无追补突发
```

结束后按流打印：**收到字节数、首字节耗时（TTFB）、DATA 帧数、是否完整、
内容校验（对确定性环模式求字节和）**。服务器端每轮打印
`grants={流:字节(w=权重)}` 与 `window_blocked`，可直接观察加权分配、
同轮转赠与补窗回归。

常用参数：`--size --window --boost-at --pause-at --resume-at
--high-weight`（均有默认值）。

## 配置（环境变量）

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `H2_ROUND_BUDGET` | 5000 | 每连接每轮共享 DATA 字节额度 |
| `H2_ROUND_INTERVAL` | 0.1 | 一轮时长（秒） |
| `H2_MAX_FRAME_PAYLOAD` | 16384 | 单个 DATA 帧最大 payload |
| `H2_DEFAULT_ARTIFACT_SIZE` | 200000 | `/artifact` 默认大小 |
| `H2_MAX_ARTIFACT_SIZE` | 10000000 | 单流制品大小上限 |
| `H2_HOST` / `H2_PORT` | 0.0.0.0 / 8080 | 监听地址 |

## 设计说明与边界

- 一个 TCP 连接对应一个 `H2ConnectionHandler` 和一个调度循环，因此
  「共享额度」天然是每连接隔离的。
- 调度器与 h2 解耦：只依赖 `weight/window/remaining/credit` 四个字段，
  所有需求语义都能在不启动网络的情况下用单元测试验证。
- 当前为明文 h2c、单进程事件循环；没有 TLS、多进程/多机协同与落盘制品
  （制品是即时生成的确定性字节）。
