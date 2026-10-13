# `aeron-go` One-to-One Byte Ring Buffer 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 `aeron-go` 中交付与 Agrona 2.5.0 布局和行为兼容、经过双向 Java mmap 互操作验证的 `ringbuffer.OneToOne`，供 matching 的固定线程热路径复用。

**Architecture:** 先冻结官方 Agrona/Aeron 源码证据并修复 `atomic.Buffer` 的最小边界、对齐、race/checkptr 基础，再按 descriptor/core、claim/state、跨语言互操作、Linux 性能资格逐层实现。通用 ring 只处理变长字节消息；matching 的 slot-to-byte 预算、sticky fault、线程绑核和业务 owner 另立计划，且只引用最终通过资格的精确 `aeron-go` commit。

**Tech Stack:** Go 1.20、`sync/atomic`、Agrona 2.5.0、Aeron C 1.52.3、Java 21、共享 mmap、Go race detector、Linux amd64/arm64。

**Spec:** `docs/superpowers/specs/2026-10-13-one-to-one-ring-buffer-design.md`

## Global Constraints

- 主语义源固定为 Agrona 2.5.0；Aeron C 1.52.3 仅作交叉校验，不跟随 `master`。
- 每个提交前必须由独立 agent 审阅实际 diff；实质性修订后重新审阅。
- 热路径不得阻塞、重试、记录日志、启动 goroutine、使用 channel、mutex 或 sleep；满环立即返回。
- 数据区容量为 2 的幂且至少 16 字节，trailer 固定 768 字节，record header/alignment 固定 8 字节。
- `int64` 原子地址必须 8 字节对齐；首版生产资格只覆盖 64-bit amd64/arm64。
- 初始化完成后的 Write、Read、TryClaim/Commit 稳态路径必须为 `0 allocs/op`。
- 并发正确性不得依赖随机数、随机调度或业务时间；时间只能作为测试总超时。
- 正式 Linux 测试必须绑独占物理核、预热至少 15 秒并报告 throughput、p50、p99、p99.9、max。
- `ManyToOne`、matching 业务接线、生产 owner 的 CPU affinity 和持久化 ring 恢复不属于本计划；资格 runner 的 CPU affinity 属于本计划。
- 新增的上游移植文件保留 Real Logic Apache-2.0 attribution/header。

## Review Focus

- 负 offset/length、`int32` 加法溢出与末端空 region：validator 必须返回错误，不能越界或退出进程；Task 1 覆盖。
- wrap 后旧的正 record length：producer 必须预清零下一 header，consumer 不能看到幽灵消息；Task 2 覆盖多轮绕回。
- producer claim 后死亡：consumer 必须停在负 length，`Unblock` 返回 false，不能跳过；Task 3 覆盖。
- handler panic 或非法 `ControlledAction`：只推进契约允许的 head，当前消息的保留/消费必须与设计一致；Task 3 覆盖。
- Java/Go 实时并发下的 full→恢复和部分 payload 可见性：共享 mmap 双向百万消息测试必须证明不丢失、不重复、不乱序；Task 4 覆盖。

---

### Task 0: 冻结官方上游源码与生成证据

**Files:**
- Create: `aeron/ringbuffer/testdata/upstream-manifest.txt`
- Create: `aeron/ringbuffer/testdata/README.md`
- Create: `scripts/verify-spsc-upstream.sh`

**Interfaces:**
- Consumes: 官方 Agrona `2.5.0` tag、Aeron `1.52.3` tag、官方 Agrona 2.5.0 JAR。
- Produces: fail-closed 的 `scripts/verify-spsc-upstream.sh`；后续任务引用的 tag commit SHA、源文件 SHA-256、Agrona JAR SHA-256 与关键 class identity。

- [ ] **Step 1: 写失败的资格脚本测试场景**

在脚本中固定检查：`AGRONA_SRC`、`AERON_SRC`、`AGRONA_JAR` 均存在；两个 checkout 的 tag/commit 与 manifest 相同；指定 Java/C 源文件和 Agrona JAR 的 SHA-256 相同；JAR manifest 的 Implementation-Version 为 `2.5.0`；`OneToOneRingBuffer.class`、`RingBufferDescriptor.class`、`RecordDescriptor.class` 的 SHA-256 与 manifest 相同；Java major version 为 21。任一条件不满足必须非零退出并说明缺失项。

- [ ] **Step 2: 在证据缺失状态运行脚本，验证 fail closed**

Run: `AGRONA_SRC=/nonexistent AERON_SRC=/nonexistent AGRONA_JAR=/nonexistent ./scripts/verify-spsc-upstream.sh`

Expected: FAIL，退出码非零，输出明确指出缺失路径；不得 skip 或回退到本机脏的 `/Users/alphawu/work/cc/aeron`。

- [ ] **Step 3: 建立干净只读 checkout 并记录 manifest**

manifest 必须包含：

- Agrona tag `2.5.0`、解析后的 commit SHA、`OneToOneRingBuffer.java`、`RingBufferDescriptor.java`、`RecordDescriptor.java` SHA-256；
- Aeron tag `1.52.3`、解析后的 commit SHA、`aeron_spsc_rb.c`、`aeron_rb.h` SHA-256；
- 官方 Agrona 2.5.0 JAR SHA-256、Implementation-Version 和三个关键 class 的 SHA-256；
- 生成日期和生成命令，不记录机器私有绝对路径。

- [ ] **Step 4: 用真实官方源码和 Java 21 验证 manifest**

Run: `PATH=/opt/homebrew/opt/openjdk@21/bin:$PATH AGRONA_SRC=/abs/agrona-2.5.0 AERON_SRC=/abs/aeron-1.52.3 AGRONA_JAR=/abs/agrona-2.5.0.jar ./scripts/verify-spsc-upstream.sh`

Expected: PASS，并打印每个固定版本与校验值。

- [ ] **Step 5: 独立 actual-diff review 后提交**

```bash
git add aeron/ringbuffer/testdata/upstream-manifest.txt aeron/ringbuffer/testdata/README.md scripts/verify-spsc-upstream.sh
git commit -m "test(ringbuffer): freeze SPSC upstream evidence"
```

### Task 1: 修复 `atomic.Buffer` 的最小安全前置

**Files:**
- Modify: `aeron/atomic/buffer.go`
- Modify: `aeron/atomic/buffer_test.go`
- Create: `aeron/atomic/buffer_validation_test.go`
- Create: `aeron/atomic/buffer_race_test.go`

**Interfaces:**
- Consumes: 现有 `Buffer{bufferPtr,length}`，不引入 allocation owner。
- Produces: `ValidateRegion(index, length, capacity int32) error`；`(*Buffer).ValidateAlignment(offset, alignment int32) error`；SPSC 可被 race detector 观察的 plain/atomic primitives。

- [ ] **Step 1: 写 validator 和 legacy unsafe 路径的失败测试**

测试名和断言：

- `TestValidateRegionRejectsNegativeAndOverflowingRegions`：负 index、负 length、`index > capacity`、`length > capacity-index` 均返回 `ErrInvalidRegion`；`index==capacity,length==0` 成功。
- `TestValidateAlignmentUsesBackingAddressAndOffset`：4/8 字节对齐成功，偏移或 backing pointer 未对齐返回 `ErrUnaligned`；alignment <= 0 或非 2 次幂返回 `ErrInvalidAlignment`。
- `TestMakeBufferDoesNotAcceptUintptr`：未文档化的 `uintptr` 分支不再转换为 `unsafe.Pointer`；空 `[]byte{}` 不索引 `arr[0]`。
- 修正现有 `TestInit` 使用 `unsafe.Pointer(&bytes[0])`；原子测试只使用对齐 offset。

- [ ] **Step 2: 运行 atomic test/race/vet，记录当前失败**

Run:

```bash
GOCACHE=/tmp/aeron-go-spsc go test ./aeron/atomic -count=1
GOCACHE=/tmp/aeron-go-spsc-race go test -race ./aeron/atomic -count=1
GOCACHE=/tmp/aeron-go-spsc-vet go vet ./aeron/atomic
```

Expected: 新测试因 validator/sentinel 不存在失败；现有基线的 race/checkptr 与 vet 在 `uintptr -> unsafe.Pointer` 处失败。

- [ ] **Step 3: 实现最小 validator 与 panic 兼容层**

新增：

```go
var ErrInvalidRegion = errors.New("atomic buffer region is invalid")
var ErrInvalidAlignment = errors.New("atomic buffer alignment is invalid")
var ErrUnaligned = errors.New("atomic buffer address is unaligned")

func ValidateRegion(index, length, capacity int32) error
func (buf *Buffer) ValidateAlignment(offset, alignment int32) error
```

`ValidateRegion` 使用不溢出的 `index < 0 || length < 0 || index > capacity || length > capacity-index`。保留现有 accessor 签名；`BoundsCheck` 调 validator 后 `panic(err)`，不再 `log.Fatal`。删除未文档化的 `uintptr` 转换分支；安全处理空 slice。

- [ ] **Step 4: 让 SPSC 所需 primitive 对 race detector 可见**

仅从 SPSC 会调用的 `Get/PutInt32`、`Get/PutInt64`、volatile/ordered int32/int64、`GetAndAddInt64`、`PutBytes`、`GetBytes` 及 validator 路径移除 `//go:norace`；不顺手重构其他包。

- [ ] **Step 5: 添加 publication happens-before race 测试并跑全门槛**

`TestBufferAtomicLengthPublishesPlainPayload` 用固定序列让一个 producer 先写 plain payload 再 ordered positive length，让 consumer volatile 读 length 后校验 payload；不得 sleep 或随机化。启动屏障只能发生在传输开始前；从第一条 payload 写入到最后一条 payload 校验完成之间，不得使用 channel、mutex 或其他同步，唯一跨线程 happens-before 必须来自 `PutInt32Ordered`/`GetInt32Volatile`。

Run:

```bash
GOCACHE=/tmp/aeron-go-spsc go test ./aeron/atomic ./aeron/ringbuffer -count=1
GOCACHE=/tmp/aeron-go-spsc-race go test -race ./aeron/atomic ./aeron/ringbuffer -count=1
GOCACHE=/tmp/aeron-go-spsc-vet go vet ./aeron/atomic ./aeron/ringbuffer
GOCACHE=/tmp/aeron-go-spsc-all go test ./... -count=1
GOCACHE=/tmp/aeron-go-spsc-compile go test ./... -run '^$' -count=1
GOCACHE=/tmp/aeron-go-spsc-vet-all go vet ./...
```

Expected: atomic/ringbuffer、全仓 compile 与全仓 vet PASS，race/checkptr 不再被 legacy uintptr 路径阻断。若全仓运行测试存在环境或既有失败，必须在未应用 Task 1 的干净基线用相同命令复现、记录逐项前后差异；新增失败阻止提交。

- [ ] **Step 6: 独立 actual-diff review 后提交**

```bash
git add aeron/atomic/buffer.go aeron/atomic/buffer_test.go aeron/atomic/buffer_validation_test.go aeron/atomic/buffer_race_test.go
git commit -m "fix(atomic): validate regions and aligned atomic access"
```

### Task 2: 实现 descriptor、constructor 与 write/read/wrap 核心

**Files:**
- Create: `aeron/ringbuffer/onetoone.go`
- Create: `aeron/ringbuffer/onetoone_test.go`

**Interfaces:**
- Consumes: Task 1 的 `ValidateRegion`、`ValidateAlignment` 和 race-visible Buffer primitives；Task 0 固定的 Java/C 算法证据。
- Produces: `Handler`、`OneToOne`、`NewOneToOne`、`Write`、`Read`、`Capacity`、`MaxMsgLength`、`Buffer`；private immutable descriptor constants 和 sentinel errors。

- [ ] **Step 1: 写 constructor/API 的失败测试**

覆盖 nil Buffer、nil backing pointer、总长不足、data capacity 非 2 次幂、data capacity <16、未对齐 backing、所有 trailer int64 offset，以及合法 16/64/1024 data capacity。断言 Agrona 规则：capacity 16 的 max message 为 0；其他容量为 `max(8, capacity/8)`。实现可直接测试的 private `validateWordSize(bits int) error`：32 返回 `ErrUnsupportedArchitecture`，64 成功；constructor 用 `strconv.IntSize` 调它，不依赖未对齐 64-bit atomic 的偶然行为。

- [ ] **Step 2: 实现公共类型和 constructor**

严格实现 spec §6 的签名。OneToOne 使用 private `const` 保存 descriptor，不读取可由外部修改的现有 `RecordDescriptor` var；暂不改变 `ManyToOne` API。constructor 只检查声明长度、布局和地址对齐，不清零或扫描 data 区。

- [ ] **Step 3: 写 Write/Read RED 测试**

覆盖非法 type、负 offset/length、max/max+1、nil source、虚拟地址 overlap、零 payload、FIFO、messageLimit、满环不改未消费记录、消费后恢复容量。空 ring 上 nil handler 不触发 panic；存在可交付消息时 nil handler 自然 panic。`messageLimit <= 0` 返回 0 且不消费。

- [ ] **Step 4: 实现核心 Write/Read**

```go
type Handler func(msgTypeID int32, buffer *atomic.Buffer, index, length int32)

func (rb *OneToOne) Write(msgTypeID int32, src *atomic.Buffer, srcIndex, length int32) (bool, error)
func (rb *OneToOne) Read(handler Handler, messageLimit int) int
```

生产者按 spec §8-9 顺序发布：tail、下一 header 预清零、负 length、payload/type、正 length。消费者只凭 volatile positive length 交付；一次 Read 不跨物理末端。

- [ ] **Step 5: 写 exact-end/wrap/stale-header RED 测试并实现 `claimCapacity`**

测试精确覆盖：exact-end；wrap padding；先发布 padding 后起点仍 full；padding 后下次 Read 才读起点；至少三轮绕回后旧 header 不产生幽灵消息；near-`MaxInt64` 位置取模。`claimCapacity` 只能由 producer 调用，不使用 CAS/锁。

- [ ] **Step 6: 跑核心重复、race、vet 与 allocation 测试**

Run:

```bash
go test ./aeron/ringbuffer -run 'TestOneToOne' -count=100
go test -race ./aeron/atomic ./aeron/ringbuffer -run 'TestOneToOne|TestBuffer' -count=1
go vet ./aeron/atomic ./aeron/ringbuffer
```

Expected: PASS；`testing.AllocsPerRun` 对初始化后的 Write/Read 为 0。

另执行 `GOOS=linux GOARCH=386 go test -c ./aeron/ringbuffer -o /tmp/rb-386.test`，确认 32-bit 版本可编译；`validateWordSize(32)` 单元测试提供启动拒绝逻辑证据。这里不声称实际运行过 386 constructor，也不授予 32-bit 生产资格。

- [ ] **Step 7: 独立 actual-diff review 后提交**

```bash
git add aeron/ringbuffer/onetoone.go aeron/ringbuffer/onetoone_test.go
git commit -m "feat(ringbuffer): add SPSC write and read core"
```

### Task 3: 实现 claim、controlled read、状态 API 与 Go 并发证明

**Files:**
- Modify: `aeron/ringbuffer/onetoone.go`
- Create: `aeron/ringbuffer/onetoone_claim_test.go`
- Create: `aeron/ringbuffer/onetoone_concurrent_test.go`

**Interfaces:**
- Consumes: Task 2 的 private `claimCapacity` 和 record publication protocol。
- Produces: spec §6 剩余 API：`TryClaim/Commit/Abort/ControlledRead`、positions、size、correlation、heartbeat、`Unblock=false`。

- [ ] **Step 1: 写 claim 生命周期 RED 测试**

覆盖成功 claim/commit、claim/abort 变 padding、非法 payload offset、非负 length、重复完成、未完成 claim 阻断 consumer、多个 outstanding claim 按各自 offset 完成、full 返回 `ErrFull`。

- [ ] **Step 2: 实现 claim API**

```go
func (rb *OneToOne) TryClaim(msgTypeID, length int32) (int32, error)
func (rb *OneToOne) Commit(payloadIndex int32) error
func (rb *OneToOne) Abort(payloadIndex int32) error
```

不维护 claim map 或锁；仅从 payload offset 反推 header 并验证仍为负 length。

- [ ] **Step 3: 写 controlled read 与 panic 语义 RED 测试**

逐一固定 Abort、Break、Commit、Continue；零值必须 Abort；`messageLimit <= 0` 返回 0；非法 action 必须 panic、保留当前消息并只推进此前完成的 head；普通 handler panic 按 Agrona finally 语义消费当前已扫描消息。

- [ ] **Step 4: 实现 controlled read 和状态 API**

严格采用 spec §6 签名与 §10 表格。测试并实现 ProducerPosition/ConsumerPosition 的初始值和推进值；`Size()` 做 head-tail-head 稳定快照并在异常瞬时值及 near-`MaxInt64` 场景 clamp 到 `[0,capacity]`。`NextCorrelationID` 单调递增并覆盖 near-overflow；heartbeat round-trip；`Unblock()` 固定 false。

- [ ] **Step 5: 写固定序列的 Go 并发 RED 测试**

两组测试各交换至少 3,000,000 条固定变长 payload：

- `TestOneToOneConcurrentWriteRead`：sequence + checksum，确定性制造 full→consumer 释放→恢复。
- `TestOneToOneConcurrentClaimCommitRead`：claim 写 payload后 commit；周期性 abort 的序号由固定公式决定。

测试协调可用 goroutine/channel，但 ring 数据只能走 OneToOne API；不得 sleep、随机数或时间语义。

- [ ] **Step 6: 跑 race、重复与全包测试**

Run:

```bash
go test ./aeron/ringbuffer -run 'TestOneToOne' -count=100
go test -race ./aeron/ringbuffer -run 'TestOneToOneConcurrent' -count=1 -timeout=10m
go test ./aeron/... ./archive/... ./cluster/... -count=1
go vet ./aeron/atomic ./aeron/ringbuffer
```

Expected: 全部 PASS，数百万条序列无丢失、重复、乱序或 checksum 错误。

- [ ] **Step 7: 独立 actual-diff review 后提交**

```bash
git add aeron/ringbuffer/onetoone.go aeron/ringbuffer/onetoone_claim_test.go aeron/ringbuffer/onetoone_concurrent_test.go
git commit -m "feat(ringbuffer): complete SPSC claims and controlled reads"
```

### Task 4: 建立 Java 21 双向实时 mmap 互操作 Gate

**Files:**
- Create: `aeron/ringbuffer/testdata/OneToOneRingBufferInterop.java`
- Create: `aeron/ringbuffer/onetoone_java_integration_test.go`
- Modify: `scripts/verify-spsc-upstream.sh`
- Modify: `aeron/ringbuffer/testdata/README.md`

**Interfaces:**
- Consumes: Task 0 固定 artifact、Task 3 完整 OneToOne API。
- Produces: build tag `aeron` 下的 Java producer/Go consumer 与 Go producer/Java consumer 实时资格测试；缺证据时 fail-closed 的脚本入口。

- [ ] **Step 1: 写 Java fixture 编译与 descriptor RED 测试**

Go 测试显式使用 Java 21 `javac/java`，classpath 只使用已验证的 `AGRONA_JAR`，临时编译 fixture；fixture 不依赖 `aeron-all`，避免 classpath 中混入另一份 `org.agrona`。校验 capacity、max length、trailer offsets、head/tail、correlation、heartbeat。普通 `go test` 不依赖 Java；资格脚本不得把 skip 当通过。

- [ ] **Step 2: 实现共享 mmap 与显式启动屏障**

文件布局为 ring bytes + 独立 control page。双方 attach 并校验身份后，producer 先把 ring 填满并观察一次 full，control page 放行 consumer，再交换固定序列。control page 只协调测试阶段，不承载 ring payload。

- [ ] **Step 3: 写 Java producer → Go consumer RED/GREEN**

至少 3,000,000 条固定变长消息，覆盖普通 write、exact-end、padding/wrap、claim/commit、claim/abort；校验 sequence/checksum、无部分 payload、full 后恢复。

- [ ] **Step 4: 写 Go producer → Java consumer RED/GREEN**

复用同一数据协议与断言，方向相反；同时核对最终 head/tail、correlation 和 heartbeat。

- [ ] **Step 5: 运行 fail-closed 资格入口**

Run:

```bash
PATH=/opt/homebrew/opt/openjdk@21/bin:$PATH \
AGRONA_SRC=/abs/agrona-2.5.0 AERON_SRC=/abs/aeron-1.52.3 \
AGRONA_JAR=/abs/agrona-2.5.0.jar \
./scripts/verify-spsc-upstream.sh --run-interop
```

Expected: manifest、Agrona 2.5.0 JAR 和关键 class identity 验证 PASS；两个实时方向均 PASS。直接 `go test -tags=aeron` 若缺 `AGRONA_JAR` 可按仓库惯例 skip，但不得用于资格声明。

- [ ] **Step 6: 独立 actual-diff review 后提交**

```bash
git add aeron/ringbuffer/testdata/OneToOneRingBufferInterop.java aeron/ringbuffer/onetoone_java_integration_test.go aeron/ringbuffer/testdata/README.md scripts/verify-spsc-upstream.sh
git commit -m "test(ringbuffer): verify live Java Go SPSC interop"
```

### Task 5: Benchmark 与 Linux amd64/arm64 生产资格

**Files:**
- Create: `aeron/ringbuffer/onetoone_benchmark_test.go`
- Create: `aeron/ringbuffer/onetoone_linux_qualification_test.go`
- Create: `scripts/qualify-spsc-linux.sh`
- Create: `docs/benchmarks/one-to-one-ring-buffer.md`

**Interfaces:**
- Consumes: Task 3 完整 API、Task 4 interop Gate。
- Produces: 普通 benchmark；Linux-only 固定核资格入口；可复现的指标报告。

- [ ] **Step 1: 写 benchmark 与零分配断言**

覆盖 payload 8、64、max；最小、典型、批准最大容量；producer-only、consumer-only、双线程 steady-state、TryClaim/Commit、full/recovery。所有 steady-state case 调 `ReportAllocs`；测试断言初始化后 Write/Read/Claim/Commit 为 0 allocs/op。

- [ ] **Step 2: 实现 Linux-only 资格 runner**

`scripts/qualify-spsc-linux.sh` 必须检查 Linux、amd64/arm64、两个独占 CPU 参数和至少 15 秒预热；Go 测试内 `LockOSThread` 并用 `golang.org/x/sys/unix.SchedSetaffinity` 绑核。输出 throughput、p50、p99、p99.9、max 和 full 次数；无绝对 CI 纳秒阈值。runner 提供两个互斥模式：

- `--record-candidate <json>`：生成首份候选指标，仍强制平台、双核、预热和完整指标，但输出/JSON 必须标记 `NOT_QUALIFIED`，不得打印 PASS；
- `--baseline <json> --max-throughput-regression-percent <n> --max-latency-regression-percent <n>`：正式资格模式，缺任一参数即 fail closed。

两种模式都记录 commit、机器/CPU 和参数；资格模式另记录逐项差异和 PASS/FAIL。

- [ ] **Step 3: 本机跑普通 benchmark 与交叉编译**

Run:

```bash
go test ./aeron/ringbuffer -run '^$' -bench '^BenchmarkOneToOne' -benchmem
GOOS=linux GOARCH=amd64 go test -c ./aeron/ringbuffer -o /tmp/rb-amd64.test
GOOS=linux GOARCH=arm64 go test -c ./aeron/ringbuffer -o /tmp/rb-arm64.test
```

Expected: benchmark 完成且 steady-state 为 0 allocs/op；两种 Linux 架构编译成功。交叉编译不计作运行资格。

- [ ] **Step 4: 在指定 Linux 机器实际运行两种架构/可用架构 Gate**

先在固定机器生成首份 candidate 指标：

Run: `./scripts/qualify-spsc-linux.sh --producer-cpu <P> --consumer-cpu <C> --warmup 15s --duration <approved> --record-candidate /tmp/spsc-candidate.json`

Expected: 压力测试和完整指标生成成功，但终态明确为 `NOT_QUALIFIED`。用户审阅后把该 JSON 冻结为 baseline；冻结本身不是资格通过。随后以本计划预先建议的 10% 回退比例运行：

Run: `./scripts/qualify-spsc-linux.sh --producer-cpu <P> --consumer-cpu <C> --warmup 15s --duration <approved> --baseline <approved.json> --max-throughput-regression-percent 10 --max-latency-regression-percent 10`

Expected: race/压力测试 PASS；`candidate throughput >= baseline throughput * 0.90`，且 `candidate p50/p99/p99.9 <= baseline 对应分位 * 1.10`；max 只报告不作易抖动 Gate；报告完整五项指标和吞吐并给出 PASS。用户批准本计划即批准 10% 的首版回退比例；变更比例须先修订计划。arm64 若没有目标机器，状态必须明确为“未取得生产资格”，不能由 amd64 或交叉编译代替。

- [ ] **Step 5: 独立 actual-diff review 后提交**

```bash
git add aeron/ringbuffer/onetoone_benchmark_test.go aeron/ringbuffer/onetoone_linux_qualification_test.go scripts/qualify-spsc-linux.sh docs/benchmarks/one-to-one-ring-buffer.md
git commit -m "perf(ringbuffer): qualify SPSC on pinned Linux cores"
```

### Task 6: 全仓资格、上游提交准备与 matching 接线边界

**Files:**
- Modify: `aeron/ringbuffer/testdata/README.md`
- Create: `docs/superpowers/reviews/2026-10-13-one-to-one-ring-buffer-qualification.md`

**Interfaces:**
- Consumes: Tasks 0-5 的所有提交和证据。
- Produces: 精确 `aeron-go` qualification commit、完整验证矩阵、供后续 matching 计划引用的 API/容量边界。

- [ ] **Step 1: 跑完整 Go、race、vet、interop 和 benchmark Gate**

至少执行并记录：

```bash
go test ./...
go test -race ./aeron/atomic ./aeron/ringbuffer
go vet ./...
./scripts/verify-spsc-upstream.sh --run-interop
go test ./aeron/ringbuffer -run '^$' -bench '^BenchmarkOneToOne' -benchmem
```

Expected: 全部 PASS；任何既有全仓失败必须在干净基线复现并列明，不能静默排除。

- [ ] **Step 2: 对照 spec 做完成定义审计**

资格文档逐项列出 spec §15 七项状态。matching 尚未完成的 slot-to-byte、sticky fault、owner 集成标为后续计划，不得据此宣称 matching 热路径已完成。

- [ ] **Step 3: 整理上游 PR 映射说明**

README/资格文档说明 Agrona Java 与 Aeron C 到 Go 的函数映射、Go `Size() int64` 的表面偏差、SC atomic 的原因、虚拟地址 overlap 检测边界和 64-bit 支持范围。

- [ ] **Step 4: 全分支独立 review 后提交资格记录**

```bash
git add aeron/ringbuffer/testdata/README.md docs/superpowers/reviews/2026-10-13-one-to-one-ring-buffer-qualification.md
git commit -m "docs(ringbuffer): record SPSC production qualification"
```

完成后冻结精确 `aeron-go` commit。另写 matching 实施计划，只做：更新依赖、`R=align8(8+maxPayload)`、`nextPow2((slotBudget+1)*R)` checked arithmetic、全 offset 容量验证、sticky fault、固定线程 owner、CPU affinity 与真实 split 集成；不得在本计划中提前接入半成品 commit。
