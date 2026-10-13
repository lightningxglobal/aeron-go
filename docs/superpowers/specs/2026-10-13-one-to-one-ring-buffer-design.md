# `aeron-go` One-to-One Byte Ring Buffer 设计

日期：2026-10-13
状态：设计已独立评审通过，待用户审阅
目标仓库：`github.com/lirm/aeron-go`
生产基线：Aeron 1.52.3、Agrona 2.5.0

## 1. 目的

在 `aeron-go` 中增加可复用、可向上游提交的单生产者单消费者字节环 `ringbuffer.OneToOne`。它用于同一进程内两个固定线程之间传递变长二进制消息，并保持 Agrona `OneToOneRingBuffer` 的布局与行为语义。matching 只消费该通用组件，不维护私有 SPSC 实现。

成功标准：

- 单生产者和单消费者并发时不丢失、不重复、不乱序，不覆盖未消费消息；
- full、wrap、padding、claim、abort 和 controlled read 与固定的 Java 基线一致；
- 初始化后正常 `Write`、`Read`、`TryClaim/Commit` 路径零分配；
- 满环立即返回，不重试、不阻塞、不启动 goroutine，不使用 channel、mutex、sleep 或日志；
- Java 写/Go 读与 Go 写/Java 读共享 backing file 的互操作测试通过；
- `go test`、`go test -race`、`go vet` 以及目标 Linux amd64/arm64 压力测试通过。

## 2. 规范来源

主规范固定为：

- Agrona 2.5.0 [`OneToOneRingBuffer`](https://github.com/aeron-io/agrona/blob/2.5.0/agrona/src/main/java/org/agrona/concurrent/ringbuffer/OneToOneRingBuffer.java)；
- Agrona 2.5.0 [`RingBufferDescriptor`](https://github.com/aeron-io/agrona/blob/2.5.0/agrona/src/main/java/org/agrona/concurrent/ringbuffer/RingBufferDescriptor.java) 和 [`RecordDescriptor`](https://github.com/aeron-io/agrona/blob/2.5.0/agrona/src/main/java/org/agrona/concurrent/ringbuffer/RecordDescriptor.java)。

交叉校验固定为：

- Aeron C 1.52.3 [`aeron_spsc_rb`](https://github.com/aeron-io/aeron/blob/1.52.3/aeron-client/src/main/c/concurrent/aeron_spsc_rb.c)；
- Aeron C 1.52.3 [`aeron_rb.h`](https://github.com/aeron-io/aeron/blob/1.52.3/aeron-client/src/main/c/concurrent/aeron_rb.h)。

不得跟随 Agrona 或 Aeron 的 `master` 分支直接移植。版本升级必须单独比较语义和布局后再决定。Java 与 C 在极小容量的 `maxMessageLength` 计算上有差异，本实现以 Agrona 2.5.0 为准，并将差异写入测试说明。

实施与评审必须从官方 tag 建立独立、干净的只读源码 checkout，并在 fixture manifest 中记录 tag、解析后的 commit SHA 和被比对文件的 SHA-256。当前机器上的 `/Users/alphawu/work/cc/aeron` 是脏的 `1.48.0-SNAPSHOT` checkout，HEAD 为 `2dad1ce37cb658fd7a09dfa841e1081abd9f50f1`，不得作为 1.52.3 证据。官方 tag 或校验值无法取得时，互操作 Gate 直接失败，不能用该旧 checkout 代替。

当前 `aeron-go` 的 `ManyToOne` 只可帮助识别现有包名、descriptor 常量和 `atomic.Buffer` 用法。它没有读取实现和 ringbuffer 自测，初始化还忽略 power-of-two 校验结果，不能作为算法基线。

## 3. 范围

本次包括：

1. `atomic.Buffer` 为 SPSC 所需的可测试边界与对齐基础；
2. 完整的 Agrona one-to-one byte-ring 公共契约；
3. 单元、并发、互操作、race 和 benchmark 验证；
4. matching 容量从业务 slot 预算转换为 byte capacity 的契约说明。

本次不包括：

- 修改或补全 `ManyToOne`；
- 固定对象槽或泛型对象队列；
- matching 的 sticky fault、业务消息和状态机；
- CPU affinity、线程生命周期和 idle strategy；
- 背压重试或自动扩容；
- 多生产者、多消费者或运行时 owner 探测；
- 持久化 ring 恢复。

## 4. 数据结构选择

采用 Agrona/Aeron C 的可变长度 byte ring，不采用 C 的 `aeron_spsc_concurrent_array_queue`。后者传递固定指针槽，没有 message type、claim、controlled read、heartbeat 或 correlation counter；直接移植到 Go 还会引入 GC 指针生命周期问题。

matching 配置中的 slot count 只是“必须同时容纳多少条最大业务责任”的预算，不是 ring 的物理槽数量。通用 `OneToOne` 的容量单位只能是字节。设 `R` 为一条最大记录对齐后的字节数，使用层按下式得到可证明的安全 data capacity：

```text
R = align8(recordHeaderBytes + maxPayloadBytes)
requiredBytes = checkedMultiply(slotCount + 1, R)
dataCapacity = nextPowerOfTwo(requiredBytes)
```

多出的一个 `R` 同时覆盖最坏 wrap padding（最大 `R-8`）和 guard header（8 字节）。例如 `slotCount=5, R=24` 时，旧公式 `5*24+8=128` 在空环 head/tail 位于 offset 16 时只能保证四条记录；新公式需要 `6*24=144`，向上取整为 256。实现必须使用 checked arithmetic，任何乘法、加法或 next-power-of-two 溢出都使启动失败。

随后必须验证：

- `slotCount` 满足 matching manifest 的批准上下限；
- `dataCapacity` 满足通用 ring 的最小值与 `int32` 上限；
- `maxPayloadBytes <= MaxMsgLength()`；
- 对每个 8 字节对齐的初始 head/tail offset，容量测试都能连续写入 `slotCount` 条最大记录而不消费；
- 如果使用层允许多种 record 上限，所有类型都先按同一个 `maxPayloadBytes` 上界计算，不采用依赖消息排列的紧凑估算。

公式给出配置下界，穷举 offset 的容量测试验证实现没有偏离证明；测试失败时启动配置必须增大到下一 power-of-two，不能降低业务 slot budget。通用库不接受 slot count，也不知道 matching 的消息类型。

## 5. 内存布局

backing buffer 由 power-of-two 字节的 data 区和 768 字节 trailer 组成：

```text
+------------------------------+
| data ring: power-of-two bytes|
+------------------------------+
| padding                      |
| tail position: int64         | offset data+128
| padding                      |
| head cache: int64            | offset data+256
| padding                      |
| head position: int64         | offset data+384
| padding                      |
| correlation counter: int64   | offset data+512
| padding                      |
| consumer heartbeat: int64    | offset data+640
| padding to trailer length 768|
+------------------------------+
```

每条记录包含：

```text
int32 recordLength
int32 messageType
byte  payload[]
padding to 8-byte alignment
```

固定语义：

- header 为 8 字节；
- record alignment 为 8 字节；
- padding message type 为 `-1`；
- data capacity 为 2 的幂且至少 16 字节；
- 单调位置使用 `int64` 字节位置；
- trailer 的全部 `int64` 地址必须 8 字节对齐；
- 第一版要求调用方在双方 attach 前提供已清零的新 ring；constructor 不清空或扫描 data 区，也不承诺从持久化的非零 mmap 恢复运行状态。

业务 sticky fault 不进入 data 区或 trailer。

## 6. 公共 API

新增文件 `aeron/ringbuffer/onetoone.go`，包名保持现有的 `rb`，导出类型名为 `OneToOne`。

公共接口：

```go
type Handler func(msgTypeID int32, buffer *atomic.Buffer, index, length int32)

type ControlledAction int8

const (
    ControlledAbort ControlledAction = iota
    ControlledBreak
    ControlledCommit
    ControlledContinue
)

type ControlledHandler func(
    msgTypeID int32,
    buffer *atomic.Buffer,
    index, length int32,
) ControlledAction

func NewOneToOne(buffer *atomic.Buffer) (*OneToOne, error)
func (rb *OneToOne) Write(msgTypeID int32, src *atomic.Buffer, srcIndex, length int32) (bool, error)
func (rb *OneToOne) TryClaim(msgTypeID, length int32) (payloadIndex int32, err error)
func (rb *OneToOne) Commit(payloadIndex int32) error
func (rb *OneToOne) Abort(payloadIndex int32) error
func (rb *OneToOne) Read(handler Handler, messageLimit int) int
func (rb *OneToOne) ControlledRead(handler ControlledHandler, messageLimit int) int
func (rb *OneToOne) Capacity() int32
func (rb *OneToOne) MaxMsgLength() int32
func (rb *OneToOne) ProducerPosition() int64
func (rb *OneToOne) ConsumerPosition() int64
func (rb *OneToOne) Size() int64
func (rb *OneToOne) NextCorrelationID() int64
func (rb *OneToOne) ConsumerHeartbeatTime() int64
func (rb *OneToOne) SetConsumerHeartbeatTime(timeMs int64)
func (rb *OneToOne) Buffer() *atomic.Buffer
func (rb *OneToOne) Unblock() bool
```

错误契约：

- `Write` 的 `(false, nil)` 只表示容量不足；非法 type、offset、length、overlap 或过大消息返回预定义 sentinel error；
- `TryClaim` 以 `ErrFull` 区分满环，以其他 sentinel error 表示调用错误；
- constructor 和 cold-path 校验可以返回带上下文的包装错误；热路径错误使用预定义值，不格式化字符串；
- `messageLimit <= 0` 与 Agrona 一样返回 0；nil handler 在没有消息时不触发，存在可交付消息并实际调用时自然 panic；容量不足不是 panic；
- API 不记录日志，也不吞掉错误。

handler 收到的是 ring 内部 buffer 的借用视图，只在回调期间有效，不得保存 offset 对应的指针或切片。API 文档必须明确单生产者、单消费者契约；误用多个生产者或多个消费者不受支持，不增加运行时锁或 owner 检测。

`ControlledAction` 的数值顺序固定为 Agrona/C 的 ABORT、BREAK、COMMIT、CONTINUE，使 Go 零值为最保守的 ABORT。Go 可以构造枚举范围外的值；`ControlledRead` 对非法 action 撤销当前记录在本轮的扫描字节、保留当前消息未消费，然后 panic。defer 仍只发布此前已完成消息的 head，禁止把非法 action 静默当作 Continue。

## 7. 原子与边界前置工作

当前 `atomic.Buffer` 的访问器大量使用 `//go:norace`，`BoundsCheck` 不拒绝负 offset/length，失败时调用 `log.Fatal`，也没有原子地址对齐验证。不能据此宣称 SPSC 已通过 race 或弱内存验证。

在实现 SPSC 前做独立的最小前置提交：

1. 新增返回 error 的 region 校验，不通过 `log.Fatal` 终止进程；
2. 新增基于 backing pointer 与 offset 的 4/8 字节对齐校验；
3. 删除 SPSC 会调用的 `atomic.Buffer` primitive 上不必要的 `//go:norace`，使 race detector 能观察 plain payload/header 访问；
4. 为这些 primitive 增加负 offset、负 length、末端越界和未对齐测试；
5. 保持现有调用者的公开签名，避免在本次顺手重构整个 buffer 包。

若移除 `//go:norace` 暴露现存非 SPSC 竞态，必须区分真实共享内存协议与 Go 内存模型中的数据竞争：本次只修复 SPSC 所需基础，其他问题单独记录并处理。不能重新添加 `//go:norace` 来让测试变绿。

SPSC constructor 首先拒绝 nil `*atomic.Buffer` 和 nil backing pointer，再根据 `atomic.Buffer` 提供的声明长度检查布局、容量和对齐；`atomic.Buffer` 无法反推出原始 allocation 或 mmap 的真实长度，该长度和映射生命周期由创建者负责。constructor 不扫描或修改 data 区。创建新 ring 时，由调用方保证在 producer/consumer attach 前清零 backing buffer；两个参与方都 attach 完成后才能开始传输。`Write` 在调用现有复制 primitive 前验证全部外部索引和长度。source 与 ring backing memory 重叠时返回错误，避免依赖 `unsafe` copy 的偶然重叠行为。

## 8. 发布和消费协议

生产者顺序：

1. 使用生产者独占的 tail 和 head cache 计算空间；
2. 缓存不足时原子加载消费者 head；
3. 计算 exact-end、wrap 和 padding；
4. 原子发布新 tail；
5. 预清零下一条记录 header；
6. 将当前 record length 写为负值，表示 claim 尚未完成；
7. 写 payload 和 message type；
8. 原子写入正 record length，发布完整消息。

消费者只能以原子读取到的正 record length 判断消息可读，不能以 tail 判断。它读取 type 和 payload、调用 handler，然后原子推进 head。

Go `sync/atomic` 当前提供顺序一致操作，强于算法需要的 acquire/release。第一版使用这些原子操作，不虚构 Go API 不提供的独立内存序。plain payload/type 写必须发生在最终正 length 原子发布之前；plain payload/type 读必须发生在正 length 原子读取之后。

producer 和 consumer 独占字段保留上游 128 字节间隔，避免 false sharing。不能为了缩小 trailer 改变布局。

## 9. 容量申请和绕回

`claimCapacity` 保持上游算法：

- `alignedRecordLength = align8(header + payload)`；
- 空间判断额外保留一个 header：`requiredCapacity = alignedRecordLength + header`；
- 消息恰好填满末端时，在发布 tail 后预清零 index 0 header；
- 消息无法连续放入末端时，末端发布 padding record，消息从 index 0 开始；
- 如果末端需要 padding、起点仍无足够连续空间，可以发布 padding 并返回 full，下一次写再从起点尝试；
- full 不能改变未消费 record，也不能覆盖消费者拥有的数据。

一次 `Read` 只扫描当前 head 到物理末端的连续区间。消费 padding 后，起点已有消息也允许下一次 `Read` 才返回。这是上游契约，不把它改成一次调用跨两段扫描。

必须保留“预清零下一 header”。缺少这一步会在多次绕回后把旧的正 length 误认为新消息。

## 10. Claim 和 controlled read

`TryClaim` 返回 payload offset，并以负 record length 表示未完成。调用者必须由同一个 producer 在后续写入 payload 后调用一次 `Commit` 或 `Abort`：

- `Commit` 把负 length 原子翻为正值；
- `Abort` 把 type 改为 padding，再原子发布正 length；
- 非法 offset、非负 length、重复 commit/abort 返回错误；
- 与 Agrona 一致，同一 producer 可以继续 claim 或 write 后续记录；消费者仍会停在最早的负 length。调用者必须保存每个 payload offset，并且只能由同一 producer 对相应 claim 完成一次 commit/abort；ring 不通过锁追踪 outstanding claims；
- producer 在线程死亡前没有完成 claim 时，消费者会停在该记录。`Unblock()` 固定返回 `false`，上层必须 fail closed 并重建该进程内 ring。

Controlled action 语义：

| Action | 当前消息计数 | 当前消息消费 | 是否继续 |
|---|---:|---:|---:|
| Abort | 否 | 否 | 否 |
| Break | 是 | 是 | 否 |
| Commit | 是 | 是并立即发布 head | 是 |
| Continue | 是 | 最终统一发布 head | 是 |

普通 `Read` 与 `ControlledRead` 使用 `defer` 保持 Agrona `finally` 语义。handler panic 时仍发布已经扫描的 head；普通 Read 的当前消息在调用 handler 前已经计入扫描字节，因此也会被消费。panic 不在 ring 内转换为业务错误。

非法 ControlledAction 是 Go 类型系统相对于 Java enum 的额外防御：当前消息从扫描字节撤销后 panic，因此只推进此前完成的消息，当前消息保留给故障恢复后的消费者。它不等同于 handler 自身 panic。

## 11. 位置、大小与溢出

位置使用与 Java/C 相同的 `int64` 单调字节计数。`Size()` 采用 head-tail-head 稳定快照，并把异常瞬时值 clamp 到 `[0, capacity]`。

实际系统中位置溢出不可达，但算法测试仍覆盖接近 `math.MaxInt64` 的取模和差值。实现不得依赖把位置转换成无符号数来掩盖溢出。

## 12. 测试资格

### 12.1 单元测试

至少覆盖：

- nil buffer、nil backing pointer、合法、过小、非 2 次幂和未对齐 backing buffer；
- trailer offset、总长度、header、padding type 和最大消息长度；
- 非法 type、负 offset/length、零长、max、max+1、source overlap；
- 空读、FIFO、多消息、limit 和消费后恢复容量；
- 满环不修改未消费数据；
- exact-end、wrap padding、padding 后仍 full、多次绕回和 stale header；
- `TryClaim/Commit/Abort`、错误 offset、重复完成和未完成 claim 阻断；
- 多个 outstanding claims 及其按 offset 完成，与 Agrona 行为一致；
- ControlledRead 的四种 action；
- ControlledAction 零值为 Abort，非法 action 保留当前消息并 panic；
- handler panic 后 head 的 Agrona 兼容行为；
- positions、size、correlation counter、heartbeat 和 near-overflow。

### 12.2 并发与竞态

- 固定种子、变长 payload，单 producer/consumer 交换至少数百万条带 sequence 和 checksum 的消息；
- 慢消费者反复打满并恢复；
- 频繁空 poll、exact-end 和多次 wrap；
- `Write/Read` 与 `TryClaim/Commit/Read` 各一组；
- 在 amd64 和 arm64 上运行；
- 第一版生产资格仅覆盖 64-bit 架构；32-bit 架构不在支持范围，构建约束或启动校验必须明确拒绝，而不是依赖未对齐 64-bit atomic 的偶然行为；
- `go test -race` 必须通过，但它是辅助证据，不能替代 Java/C 互操作和目标 Linux 压测。

并发测试不得用随机时间、sleep 或概率判断正确性。数据序列和调度屏障必须可复现；时间只用于测试总超时，不能参与消息语义。

### 12.3 Java 互操作

固定使用 Aeron 1.52.3 对应的 Agrona 2.5.0 artifact。除静态布局 fixture 外，还必须通过同一个共享 mmap 文件让两个进程实时并发运行，分别验证：

- Java producer 与 Go consumer 同时运行；
- Go producer 与 Java consumer 同时运行；
- 普通消息、exact-end、padding/wrap、claim/commit、claim/abort；
- descriptor offset、head/tail、correlation 和 heartbeat。

实时测试使用显式启动屏障，传递固定序列、checksum 和变长 payload 至少数百万次，反复覆盖 full→consumer 推进→恢复。断言不丢失、不重复、不乱序，且 consumer 永远看不到部分 payload。时间只作为整个测试的失败超时，不参与发送、消费或正确性判定。先写文件后退出、再由另一语言读取，只能作为布局 fixture，不能替代该并发 Gate。

C 实现通过源码映射矩阵和固定布局 fixture 做第二参考；首版不要求再维护一套完整 C 运行时 harness。Java/C 语义有差异时必须在测试名和设计中明确采用 Java 基线。

### 12.4 Benchmark

benchmark 覆盖 8、64 和最大 payload，最小、典型和批准最大容量，以及：

- producer-only；
- consumer-only；
- 双线程 steady-state throughput；
- `TryClaim/Commit`；
- 满环和恢复。

全部 steady-state benchmark 调用 `ReportAllocs`，目标为 `0 allocs/op`。正式报告在指定 Linux 机器绑独占物理核，预热至少 15 秒，报告 throughput、p50、p99、p99.9 和 max。CI 不设置易受机器抖动影响的绝对纳秒阈值；正式 Gate 在固定机器上相对冻结基线使用事先批准的回退比例。

## 13. 提交与评审顺序

为便于向上游提交，保持小而独立的提交：

1. `atomic.Buffer` 边界、对齐和 race 可见性前置修复；
2. descriptor 与公共类型/API；
3. `OneToOne` write/read/wrap；
4. claim、controlled read 和状态 API；
5. Java 互操作 harness 与 benchmark；
6. matching 引用新 `aeron-go` commit，并在 matching 上层完成 slot-to-byte 容量校验。

每个提交必须先由独立 agent 审阅实际 diff；实质性修改后重新审阅。`aeron-go` 内的提交必须先通过自身测试，之后才能更新 matching 的依赖。新增源文件保留与上游兼容的 Real Logic Apache-2.0 attribution/header；最终上游 PR 同时说明固定参考版本和 Java/C 到 Go 的算法映射。

## 14. 风险和处置

- **原子字段未对齐**：constructor 启动失败，不带病运行。
- **ring 满**：立即返回 full；使用层 fail closed 或按自身有界策略处理。
- **未完成 claim**：消费者停止；不自动跳过，进程级 owner 故障处理负责重建。
- **旧 header 产生幽灵消息**：由 next-header pre-zero 和多轮 wrap 测试防止。
- **race 测试假阴性**：先处理 SPSC 使用到的 `//go:norace`，并保留跨语言 fixture。
- **API 被误用为 MPSC**：GoDoc 明确 unsupported；不增加锁来容忍误用。
- **现有 ManyToOne 风险**：另建审计任务补满环、wrap 和高频注册互操作测试，不阻塞本组件，也不在本次顺手重写。

## 15. 完成定义

只有同时满足以下条件，matching 才能开始消费 SPSC：

1. 上述 API 和行为测试完成；
2. Java 双向互操作通过；
3. race、vet、amd64/arm64 压测通过；
4. 正式 Linux benchmark 给出完整指标且稳态零分配；
5. 独立 actual-diff review 无阻塞项；
6. `aeron-go` 提交固定后，matching 以精确 commit 更新依赖；
7. matching 自己验证 slot-to-byte 计算、满环 sticky fault 和两端 owner 集成。
