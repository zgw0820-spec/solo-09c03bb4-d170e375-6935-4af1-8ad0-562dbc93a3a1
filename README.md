# 现场录音分段接收与双声道点播（多场次并发重启）

现场录音的左（L）、右（R）两轨分开上传。服务端用 FastAPI 接收**同规格、定长**的 PCM 片段（段号从 1 起，可乱序），写入 WAL 并 fsync 落盘后才回执。网页上选起始段即可把"此刻连续齐备"的片段合成双声道 WAV 点播，并标出下一段缺哪个声道。断电重启后丢弃半写尾记录、找回全部已确认片段，未配对的单轨可继续补齐。

**多场次隔离**：录音师的典型操作是重启后先打开还没收完的**旧场次**（它的 WAL 很大，恢复要几秒），紧接着又要在**正在收片的场次**上传新片、点播。本服务因此把每个会话的 WAL 恢复放在**各自的后台线程**里：读索引、总结点（含半写尾截断）完成前，其它会话照常收片、回执、点播。正在收片的场次完全不会被旧场次的恢复拖住。

## 规格与配置

默认：16000 Hz / 16-bit 小端 / 单声道每轨 / 每段 1 秒 = 32000 字节。可用环境变量调整：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SAMPLE_RATE` | 16000 | 采样率（两轨一致） |
| `SEGMENT_SECONDS` | 1 | 每段时长（定长） |
| `DATA_DIR` | ./data（容器内 /data） | 数据目录，每会话一个子目录 |
| `RECOVERY_WAIT_MS` | 250 | 上传/点播最多等**本会话自己的** WAL 恢复多久，超时回 `503` + `Retry-After` |
| `ENABLE_DEBUG_CRASH` | 0（compose 里为 1） | 开启断电复现接口 `/debug/crash` |
| `ENABLE_DEBUG_RECOVERY` | 0（compose 里为 1） | 开启 `/debug/sessions`、`/debug/recovery` |
| `DEBUG_SLOW_SESSION` | 空（compose 里为 `old_20261207`） | 只让这个会话的恢复先睡一会儿（确定性复现用） |
| `DEBUG_RECOVERY_DELAY_MS` | 0（compose 里为 4000） | 上面那场恢复前的休眠毫秒数 |

> 生产：关闭 `ENABLE_DEBUG_*`，把 `DEBUG_SLOW_SESSION`/`DEBUG_RECOVERY_DELAY_MS` 置空/0。

## 启动

```bash
docker compose up -d --build
# 打开 http://localhost:8000  （网页：选场次与起始段 → 合成并播放，状态每 2 秒刷新）
```

不用 Docker 时：`cd app && pip install -r requirements.txt && DATA_DIR=./data python -m uvicorn main:app --port 8000`

## 两场录音的并发复现（核心验收）

仓库已备好 `samples/L|R/000001..000012.pcm`（正在收片的样音）与 `samples/old/L|R/...`（旧场次降调的样音，便于用耳朵区分）。重新生成：`python3 scripts/make_samples.py --variant`。

### 方式 A：Compose 标准流程（真实重启 + 真实慢恢复）

```bash
docker compose up -d --build
docker compose exec app rm -rf /data/old_20261207 /data/live_20261208   # 清掉上次演示的残留
python3 scripts/repro_two_sessions.py --seed           # 通过 HTTP 播种两场，最后 /debug/crash 断电退出
docker compose ps                                      # restart 策略会拉起 app（exit 1 → 自动重启）
python3 scripts/repro_two_sessions.py --verify         # 等 app 重新健康后立即并发核验（须在 4s 慢恢复结束前跑）
```

> `--seed` 与 compose 的 4 秒慢恢复配合工作：旧场次第一次被上传碰到的瞬间就开始恢复，
> 后续上传按 `503` + `Retry-After` 自动重试，所以播种本身也走了一遍"恢复中稍后重试"的路径。
> `--verify` 是一次性的（会补片），重跑前请重新清空 `/data` 并重新 `--seed`。

`--seed` 写入的磁盘状态：

- `old_20261207`（旧场次）：双轨 1–12，故意缺 **R:9**（只剩 L:9 未配对），最后一条记录只写了 30 字节就断电 → 重启后必须丢弃这条半写尾。
- `live_20261208`（正在收片）：双轨 1–6 已确认。

重启后旧场次第一次被访问才开始恢复；compose 里把它的恢复设为 4 秒（`DEBUG_SLOW_SESSION` + `DEBUG_RECOVERY_DELAY_MS`，模拟超大 WAL 的重放耗时）。`--verify` 会先打开旧场次触发恢复，然后在恢复期间并发：

- 给正在收片的场次上传第 7、8 段（新片）；
- 给正在收片的场次点播第 1 段（已有双轨片段）；
- 给正在收片的场次查询状态；
- 对旧场次查询 / 点播 / 补传旧片。

脚本核对（均以服务端 `X-Server-Time` 头为准，不看客户端时钟）：

- 正在收片场次的两个新片回执都是 `201 stored`（**落盘后才回执**），且服务端时间**早于**旧场次恢复完成时间；
- 正在收片场次的点播返回 `200 audio/wav`、覆盖第 1–6 段，响应时间同样早于旧场次恢复完成；
- 旧场次的点播/补片在恢复中立即返回 `503` + `Retry-After: 1`（不阻塞别的会话），`/status` 立即返回 `200` 的恢复进度；
- 恢复完成后旧场次：双轨 1–12 找回、半写尾 30 字节已丢弃、未配对 `L:9` 仍在、点播到第 12 段；补 `R:9` 回 `201` 后点播覆盖到第 12 段；重送 `200 duplicate`、冲突 `409`。

### 方式 B：无 Docker（用磁盘数据和真实大 WAL 复现）

```bash
# 直接写 WAL 造两场；--bulk 再给旧场次追加若干真实记录，让恢复本身就慢
python3 scripts/repro_two_sessions.py --prepare --data data --bulk 12000
DATA_DIR=data ENABLE_DEBUG_CRASH=1 ENABLE_DEBUG_RECOVERY=1 \
  python3 -m uvicorn main:app --port 8000       # 在 app/ 下
python3 scripts/repro_two_sessions.py --verify    # 旧场次约 1–3 秒恢复，期间并发核验
```

方式 B 不依赖 `DEBUG_SLOW_SESSION`，旧场次的慢来自真实记录重放（约 1.2 万段 ≈ 2 秒）。

## 网页点播

浏览器打开 <http://localhost:8000>：

1. 「会话」填正在收片的场次 `live_20261208`，起始段 1 → **合成并播放**：旧场次正在恢复时也能立刻听到第 1–6 段的双轨音频。
2. 换成 `old_20261207` 再点播：恢复中会提示「会话正在从 WAL 恢复，约 1 秒后自动重试」，恢复完成后自动出音频。状态网格显示两轨段号、连续齐备前缀和启动时丢弃的半写尾字节数。
3. 「接收状态」每 2 秒刷新；恢复中的会话显示进度，不影响另一个会话的网格。

> 说明：本沙箱没有 Docker，Compose 文件、Dockerfile 与实际脚本已按上述流程写好并做了等价的本地 uvicorn 验证（见下）；镜像构建与 `docker compose up` 未在此环境执行。

## API

| 方法/路径 | 说明 |
|---|---|
| `POST /sessions/{s}/segments/{L\|R}/{seq}` | 上传一段（body 为原始 PCM，须正好 32000 字节）。新片 `201`，同内容重送 `200 duplicate`，内容冲突 `409`，长度/段号非法 `422`。**本会话仍在恢复**时最多等 `RECOVERY_WAIT_MS`，仍未就绪则 `503` + `Retry-After: 1` |
| `GET /sessions/{s}/mix?start=N` | 从第 N 段起把连续双轨齐备的片段合成 stereo WAV。响应头 `X-Mix-Start/End-Segment`、`X-Mix-Next-Segment`、`X-Mix-Next-Missing-Channels`（`L`/`R`/`L,R`）。无可播段时 `404` 且同样带缺失声道头；本会话恢复中同样 `503` + `Retry-After` |
| `GET /sessions/{s}/status` | 各轨已到段号、连续齐备前缀、WAL 恢复统计；恢复中也立即 `200`，返回 `state` 与 `recovery` 进度（`tracks` 为空） |
| `GET /` | 点播网页 |
| `GET /debug/sessions` | 调试：各会话恢复时间线（`state`/`scan_ms`/`duration_ms`/`finished_at`…） |
| `POST /debug/recovery?session=&delay_ms=` | 调试：注册一个慢恢复会话（须在它被访问前调用） |
| `POST /debug/crash?session=&track=&seq=&cut=` | 调试：向 WAL 追加 `cut` 字节半条记录并 fsync，然后 `os._exit` 模拟断电 |

所有响应都带 `X-Server-Time`（服务端 epoch 秒），供脚本核对时序。

## 设计要点

- **按会话隔离恢复**：`SessionRegistry` 只在一把很短的锁下维护"会话名 → 句柄"，每个 `SessionHandle` 用自己的后台线程调用 `SegmentStore.open()`（重放 WAL、校验每条记录、截断半写尾）。锁从不跨越恢复，因此旧场次的慢恢复不会阻塞任何其它 HTTP 请求。请求只对**自己**的会话做有上限的等待，绝不等别人。
- **WAL 即存储**：每会话一个 `wal.log`，记录 = 24 字节头（magic/版本/轨/段号/长度/载荷 CRC32/头 CRC32）+ PCM 载荷。`append` 用 `pwrite` 写全后 `fsync` 才返回，回执即持久。内存索引 `(轨,段号) -> 文件偏移`，合成时 `pread` 直读 WAL，不另存副本。
- **撕裂尾恢复**：重启时从头校验每条记录（magic、头 CRC、载荷 CRC、长度须等于当前规格），首个校验失败的记录即半写尾，原地 `ftruncate` 丢弃其后全部字节；后续追加从截断点继续。已确认片段全部找回，单轨未配对的自然保留。**恢复期间不对外提供索引**：读接口要么拿到完整的 `state=ready` 索引，要么拿到 `503`，不会读到"截断到一半"的中间态。
- **幂等与冲突**：按内容 SHA-1 判重——同轨同号同内容重送直接回 `200 duplicate`（不再写 WAL）；内容不同 `409` 拒收。补片同样先 fsync 落盘再回执。
- **锁粒度**：收片用线程池 + 短锁护住"追加+索引"；合成/播放用 `pread` 读已确认偏移。事件循环里不做阻塞等待（恢复等待、`put` 都在线程池）。
- **合成**：从起始段取最长双轨齐备连续段，L/R 按帧交织成立体声，内存里拼 WAV 返回；响应头标出下一段缺的声道。

## 测试

```bash
python3 -m unittest discover -s tests -v
```

共 13 个用例：

- `tests/test_wal.py`（8 个）：撕裂头 / 撕裂载荷 / CRC 损坏 / 截断后续写 / 幂等 / 冲突 / 连续段 / 单轨跨重启补齐。
- `tests/test_recovery_isolation.py`（5 个）：慢恢复的旧会话不阻塞另一会话的回执和点播（服务端时间早于旧会话恢复完成）、旧会话的大量并发请求全部在有限时间内拿到 `503`、恢复完成后旧会话片段/单轨/半写尾/补片/重送/冲突全部符合预期、全新会话正常就绪。

## 余项

- 单进程内按会话隔离；单 WAL，未做 WAL 滚动压缩（重送不写 WAL，增长仅来自新段，暂不需要）。
- 会话规格（采样率等）是全局配置；改规格后旧 WAL 记录会因长度不符被当作尾丢弃，需换 `DATA_DIR`。
- 超大 WAL 的首次恢复仍是 O(记录数) 的 CRC + SHA-1 扫描（已在后台线程里，不阻塞其它会话）；后续优化可加持久化索引快照，把恢复缩到"校验尾段"。
- 网页为最小实现（原生 JS），无鉴权；生产部署应放在反向代理之后并关闭调试接口。
- 本环境无 Docker，Compose/Dockerfile 已写好但未实际 `up`；本地用 uvicorn 做了等价验证。
