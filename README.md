# 现场录音分段接收与双声道点播

现场录音的左（L）、右（R）两轨分开上传。服务端用 FastAPI 接收**同规格、定长**的 PCM 片段（段号从 1 起，可乱序），写入 WAL 并 fsync 落盘后才回执。网页上选起始段即可把"此刻连续齐备"的片段合成双声道 WAV 点播，并标出下一段缺哪个声道。断电重启后丢弃半写尾记录、找回全部已确认片段，未配对的单轨可继续补齐。

录音师来回点播不同场次时，进程内每打开一个场次就会持有一个 `wal.log` 句柄。服务提供**可配置的 WAL 文件描述符上限**（恢复中打开的也算）：名额满时按 LRU 关闭空闲场次的句柄（内存索引保留，再打开旧场可继续用）；若各场均有在途操作，则新场次等待或收到 `503 + Retry-After` 提示重试，而在途收片与合成不受影响。

## 规格与配置

默认：16000 Hz / 16-bit 小端 / 单声道每轨 / 每段 1 秒 = 32000 字节。可用环境变量调整：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SAMPLE_RATE` | 16000 | 采样率（两轨一致） |
| `SEGMENT_SECONDS` | 1 | 每段时长（定长） |
| `DATA_DIR` | ./data（容器内 /data） | 数据目录，每会话一个子目录 |
| `ENABLE_DEBUG_CRASH` | 0（compose 里为 1） | 开启 `/debug/crash`、`/debug/mix-gate`、`/debug/fd-pool` 复现接口 |
| `WAL_MAX_OPEN` | 16（compose 里为 8） | 单进程同时打开的 WAL 句柄上限，**含启动恢复时打开的句柄**；`0` = 不限制（旧行为） |
| `WAL_OPEN_WAIT_TIMEOUT` | 10（秒） | 名额满且所有在场场次都有在途操作时，新场次最多等待多久；超时返回 `503` 与 `Retry-After` |

## 启动

```bash
docker compose up -d --build
# 打开 http://localhost:8000  （网页：选起始段 → 合成并播放，状态表每 2 秒刷新）
docker compose ps                 # 带 healthcheck，/healthz 可探活
docker compose logs app | grep recovered   # 重启恢复统计（含 wal_fd / 池上限）
```

不用 Docker 时：`cd app && pip install -r requirements.txt && DATA_DIR=./data python -m uvicorn main:app --port 8000`

### 把句柄上限压到 2 做 /proc 核对

```bash
docker compose -f docker-compose.yml -f docker-compose.fd2.yml up -d --build
# 覆盖层把 WAL_MAX_OPEN=2、WAL_OPEN_WAIT_TIMEOUT=3，并把 scripts/、samples/ 只读挂进容器
```

## 样音与发送

仓库已备好两路样音 `samples/L/000001..000012.pcm`、`samples/R/...`（L 旋律、R 低四度和声带颤音，各 12 段）。重新生成：`python3 scripts/make_samples.py`。

```bash
# 顺序全发
python3 scripts/send_segments.py
# 乱序 + 慢发（演示边收边听）
python3 scripts/send_segments.py --session live --shuffle --delay 0.3
# 留一个声道不发（演示缺声道标注）
python3 scripts/send_segments.py --session demo --skip R:7
# 幂等重送（200 duplicate）与内容冲突（409）
python3 scripts/send_segments.py --duplicate 3 --conflict 5
```

## API

| 方法/路径 | 说明 |
|---|---|
| `POST /sessions/{s}/segments/{L\|R}/{seq}` | 上传一段（body 为原始 PCM，须正好 32000 字节）。新片 `201`，同内容重送 `200 duplicate`，内容冲突 `409`，长度/段号非法 `422`。句柄名额耗尽且等待超时返回 `503`（带 `Retry-After`，body 标记 `wal_fd_capacity`），客户端可重试 |
| `GET /sessions/{s}/mix?start=N` | 从第 N 段起把连续双轨齐备的片段合成 stereo WAV。响应头 `X-Mix-Start/End-Segment`、`X-Mix-Next-Segment`、`X-Mix-Next-Missing-Channels`（`L`/`R`/`L,R`）。无可播段时 `404` 且同样带缺失声道头。名额满可 `503` 重试 |
| `GET /sessions/{s}/status` | 各轨已到段号、连续齐备前缀、WAL 恢复统计、`fd_pool`（`max_open/open_fds/sessions`） |
| `GET /healthz` | 探活与当前池配置/计数 |
| `GET /` | 点播网页（显示 `已开/上限` 句柄数；遇 `503` 按 `Retry-After` 自动重试） |
| `POST /debug/crash?session=&track=&seq=&cut=` | 仅 `ENABLE_DEBUG_CRASH=1`：写半条 WAL 记录并 fsync 后 `os._exit(1)` |
| `POST /debug/mix-gate?session=&action=pause\|resume\|status` | 受控暂停/恢复某场 WAV 合成的检查点（复现"一场合成卡住不影响另一场补片"） |
| `GET /debug/mix-gate?session=` | 各闸门 `armed/waiting/released` |
| `GET /debug/fd-pool` | 池明细：每场 `fd_open/leases/wal_fd/last_used_age/recovered_records` 与 `open_fd_count` |

## WAL 句柄上限与场次切换

- 每个场次一个 `wal.log`、一个 WAL 描述符；`app/fd_pool.py` 的 `WalFdPool` 统一记账，`WAL_MAX_OPEN` 是同一进程内**同时打开**的 WAL fd 数硬上限。首次打开场次时 `Wal.open()` + `recover()` 用的 fd 在计数之内。
- 每次收片/合成/状态查询都通过 `pool.lease(session)` 取租约：租约期间该场 fd 保证打开（一次 WAV 合成要跨多次 `pread`，不会被中途关掉），且 `leases>0` 的场次不会被驱逐。
- 名额满且需要新槽位时，先在**空闲（leases=0）**场次里选最久未用的 LRU：`wal.close()` 关掉句柄、`fd_open=False`，但 `SegmentStore` 的内存索引与恢复统计保留；日志记 `WAL fd evicted for session ...`。下一次访问旧场只重新 `os.open`（`reopen_wal`，不重放），偏移与索引原样可用。
- 若两个槽位都被在途操作占满（例如两场合成都被闸门暂停），新场次在 `WAL_OPEN_WAIT_TIMEOUT` 内等待租约释放并被唤醒重扫；超时抛 `WalCapacityError` → `503 + Retry-After`。已有场次的在途收片（append+fsync）与合成（pread）不受池等待影响，都会正常完成。
- `WAL_MAX_OPEN=0` 退化为不限制（每场一个 fd，与旧版本一致）。

## 本地复现（推荐一键脚本）

`scripts/local_repro.sh` 会自动选用带 fastapi/uvicorn 的 Python（没有则尝试 `pip install --user -r app/requirements.txt`），然后依次：

1. `python3 -m unittest discover -s tests -v` —— **15 个用例**（原 8 个 WAL/存储用例 + 7 个 FD 池/闸门用例，含并发下 `/proc/self/fd` 句柄峰值断言）；
2. `scripts/repro_fd_cap.py auto` —— 自管三个本地服务，输出全部 `[PASS]` 与 `.repro/fd-cap-report.json`；
3. `scripts/repro_recovery.py` —— 自管服务并做两次重启的半写恢复全流程。

实测结果（本机 Python 3.11 / Linux，2026-12-08）：

- **上限 2、三场次并发**：12 线程持续 8 秒共完成约 5.6k 次 mix/status/重送请求（`mix≈2.8k / status≈1.7k / duplicate≈1.1k`），`503=0`；以 10ms 间隔采样 `/proc/<pid>/fd` 共 755 次，`wal.log` 句柄**峰值恰为 2**，三个场次均出现过句柄；随后两轮 A→B→C 切换点播全部 `200` 且 `X-Mix-End-Segment=3`，每次切换瞬间 `/proc` 句柄数 ≤ 2；三个旧场数据完好（L/R=1..3，前缀 3）。
- **名额满 + 各场在途**：用合成闸门把 cA/cB 两场 mix 卡在检查点（池快照 `leases={cA:1,cB:1}`，`/proc` 句柄=2）；cC 状态请求进入等待队列（快照 `fd_open=false`），保持等待 >0.3s；恢复 cA 后 cC 立即 `200`（实测等待 0.36s）。再把 cC 也暂停后，新场 cD 恰好等待 **3.00s** 收到 `503`，响应头 `Retry-After: 3`、body `detail.error=wal_fd_capacity`；恢复 cB 后客户端重试 cD → `200`；三个被暂停的 mix 恢复后均返回完整 WAV。
- **暂停隔离（cap=3，尚存空位）**：pA 两段齐备后武装暂停并发起 mix（阻塞、持租约，句柄 2/3）；同时给 pB 补缺失的 `R:2`，补片往返 **5ms** 即 `201 stored`，pB 连续齐备前缀变 2；恢复 pA 后点播返回 128044 字节 WAV（2 段立体声 = 2×32000×2 + 44 头）。
- **半写退出 + 并发点播/补传**：6 条已确认记录时 WAL=192144 字节；`/debug/crash cut=30` 后进程 `code=1` 退出，盘上 WAL=192174（恰多 30 撕裂字节）。重启后**第一个动作即屏障并发**发起 mix 与 `R:4` 补传：mix `200 audio/wav`（192044 字节，只含 1–3 段，头标注下一段 4 缺 `L,R`），补传 `201 stored`（12ms）；状态显示恢复 6 条记录、丢弃 30 字节尾，`L=[1,2,3] R=[1,2,3,4]`。再次重启后 7 条记录全找回、丢弃 0，补片仍可读；补 `L:4` 后合成第 1–4 段（256044 字节）；同内容重送 `200 duplicate`、篡改内容 `409`（原规则不变）。

日志与机器可读报告落在 `.repro/`（`unit-tests.log`、`fd-cap-report.log/json`、`recovery-report.log`、`logs/uvicorn-*.log`）。

### 手工 /proc 核对（也可对 Docker）

```bash
# 直接对一个已运行的 cap=2 服务做并发压测 + /proc 采样（pid 填服务进程）
python3 scripts/repro_fd_cap.py proc-check --base http://127.0.0.1:8000 \
    --pid "$(pgrep -f 'uvicorn main:app' | head -1)" --samples-dir samples

# 纯采样器：另开终端在点播/发送时观察
python3 scripts/proc_wal_count.py --pid "$(pgrep -f 'uvicorn main:app' | head -1)" \
    --seconds 20 --interval 0.02 --expect-max 2
```

Docker 下用 fd2 覆盖层后，可在容器内直接跑（覆盖层已挂载脚本与样音，PID 1 即 uvicorn）：

```bash
docker compose -f docker-compose.yml -f docker-compose.fd2.yml up -d --build
docker compose exec app python /scripts/repro_fd_cap.py proc-check \
    --base http://127.0.0.1:8000 --pid 1 --samples-dir /samples
docker compose exec app python /scripts/proc_wal_count.py --pid 1 \
    --seconds 20 --expect-max 2
```

## 断电复现（写到一半退出）

确定性复现（推荐）：

```bash
docker compose up -d --build
python3 scripts/send_segments.py --end 3                 # 先存几段
curl -X POST "http://localhost:8000/debug/crash?session=default&track=R&seq=4&cut=30"
# 进程在 WAL 追加 30 字节（半条记录）并 fsync 后直接 os._exit，容器退出
docker compose ps                                        # restart 策略会自动拉起
docker compose logs app | grep recovered                 # 丢弃 30 字节半写尾记录
curl -s localhost:8000/sessions/default/status           # 1–3 段完好，R:4 不存在
python3 scripts/send_segments.py --tracks R --start 4 --end 4   # 补片成功
```

完整的"重启后同时点播+补传、再重启、重送/冲突"自动化演示见 `scripts/repro_recovery.py` 与上文一键脚本。手动复现：`python3 scripts/send_segments.py --session demo --delay 0.5` 发送途中 `docker compose kill -s KILL app`，再 `docker compose start app`，效果相同（被 kill 时未 fsync 完成的尾记录被丢弃，已回执的片段不受影响）。

## 设计要点

- **WAL 即存储**：每会话一个 `wal.log`，记录 = 24 字节头（magic/版本/轨/段号/长度/载荷 CRC32/头 CRC32）+ PCM 载荷。`append` 用 `pwrite` 写全后 `fsync` 才返回，回执即持久。内存索引 `(轨,段号) -> WalEntry`，合成时 `pread` 直读 WAL，不另存副本。
- **撕裂尾恢复**：重启时从头校验每条记录（magic、头 CRC、载荷 CRC、长度须等于当前规格），首个校验失败的记录即半写尾，原地 `ftruncate` 丢弃其后全部字节；后续追加从截断点继续。已确认片段全部找回，单轨未配对的状态自然保留。
- **FD 预算与租约**：`WalFdPool` 以条件锁保护"状态表 + 打开计数"；租约覆盖整个 WAL 操作（含多次 pread 的合成）；LRU 只驱逐 `leases==0` 的打开场，关闭 fd 但保留索引，重开仅 `os.open`。容量耗尽时等待或 503 重试，绝不关闭在用句柄。
- **幂等与冲突**：按内容 SHA-1 判重——同轨同号同内容重送直接回 `200 duplicate`（不再写 WAL）；内容不同 `409` 拒收。
- **并发**：接收走线程池 + 每店一把锁护住"追加+索引"短临界区；池锁只在获取/释放租约与开/关 fd 时持有；合成/播放用 `pread` 无锁读已确认偏移，收片与收听互不阻塞。
- **合成**：从起始段取最长双轨齐备连续段，L/R 按帧交织成立体声，内存里拼 WAV 返回；响应头标出下一段缺的声道。

## 测试

```bash
python3 -m unittest discover -s tests -v   # 15 个用例
```

覆盖：撕裂头/撕裂载荷/CRC 损坏/截断后续写/幂等/冲突/连续段/单轨跨重启补齐（8 个原有）；FD 池 LRU 驱逐与旧场重开、忙槽超时 503、等待者在槽位释放后成功、8 线程并发下池计数与 `/proc/self/fd` 句柄峰值 ≤ 上限、`WAL_MAX_OPEN=0` 不限制、合成暂停门阻塞/恢复/未武装直通（7 个新增）。

## 交付物

- 可启动的 `docker-compose.yml`（含 healthcheck、`WAL_MAX_OPEN`/等待超时配置、持久卷、自动重启）与 `docker-compose.fd2.yml`（cap=2 复现覆盖层，挂载脚本与样音）；`Dockerfile` 原样构建 `app/`。
- 网页点播 `app/static/index.html`（句柄名额显示、503 自动重试）与随仓 24 段样音 `samples/`、生成/发送脚本。
- 本地复现：`scripts/local_repro.sh`、`repro_fd_cap.py`、`repro_recovery.py`、`proc_wal_count.py`、`repro_common.py`；新单测 `tests/test_pool.py`。

## 余项

- 单进程单 WAL，未做 WAL 滚动压缩（重送不写 WAL，增长仅来自新段，暂不需要）；FD 上限约束的是单进程句柄数，多副本/多进程部署需各自配置并共享 `DATA_DIR` 的语义不在本服务范围。
- LRU 驱逐采用"关 fd 保索引"，重开旧场有一次 `os.open`（不重放恢复）；若未来单场 WAL 极大，可再加分页/冷数据策略。
- 会话规格（采样率等）是全局配置；改规格后旧 WAL 记录会因长度不符被当作尾丢弃，需换 `DATA_DIR`。
- 网页为最小实现（原生 JS），无鉴权；生产部署应放在反向代理之后并关闭 `ENABLE_DEBUG_CRASH`（`/debug/mix-gate` 同属复现开关）。
