# ExecutionServices 与 rs-operation 组合重构实施计划

> 主控 agent 按依赖图派发 subagent，并负责接口确认、代码收拢与最终验收。使用 subagent-driven-development 执行下列复选项。本文依据先行落盘的[组合重构设计](operation-composition-design.zh_CN.md)，设计中的 R1–R6 是验收基线。

**目标**　在独立消费者中交付可运行的 IO → CPU → IO 示例，验证取消期间的资源所有权、异步清理、失败恢复与有序关闭。

**技术栈**　Rust 2024、Rust 1.94.0、当前 checkout 中的 `qubit-execution-services` 0.11 系列、发布版 `qubit-operation` 0.3.1、Tokio 1.54 版本线。

## 调度图

表中的路径相对于 `rs-execution-services/`。定义 `F=tests/fixtures/operation_consumer`，从仓库根目录运行命令。T1、T2 及 T6 各占一个顺序批次，T3–T5 同批并行。

| 任务 | 前置任务 | 最小解锁产物 | 写入集合 | 本地验证 | 集成验证归属 | 审查时机 |
| --- | --- | --- | --- | --- | --- | --- |
| T1 消费者与清理策略 | 无 | 独立 manifest、锁文件和已编译的 `scratch::register` | `F/Cargo.toml`、`F/Cargo.lock`、`F/src/lib.rs`、`F/src/scratch.rs` | fixture `cargo check --locked --lib` | T6 | 立即 |
| T2 操作流程与示例 | T1 | 和值测试通过，`Owner`、`FlowError`、`FlowHooks` 可供集成测试导入 | `F/src/lib.rs`、`F/src/flow.rs`、`F/src/owner.rs`、`F/src/main.rs`、`F/tests/happy_path.rs` | `cargo test --test happy_path`、运行示例 | T6 | 立即 |
| T3 取消与释放 | T2 | 取消与引用释放的顺序证据 | `F/tests/cancellation.rs` | `cargo test --test cancellation` | T6 | 批量 |
| T4 失败与恢复 | T2 | 提交拒绝、清理失败及重试的报告证据 | `F/tests/recovery.rs` | `cargo test --test recovery` | T6 | 批量 |
| T5 关闭次序 | T2 | Drain 和 Cancel 期间的准入及清理证据 | `F/tests/shutdown.rs` | `cargo test --test shutdown` | T6 | 批量 |
| T6 集成与交付 | T3、T4、T5 | 合并后的真实联调证据和运行说明 | `F/README.md`，返修由原写者执行 | 根 crate 回归、fixture 全量测试、示例 | T6 | 立即 |

```mermaid
flowchart TD
    T1[T1 消费者与清理策略] --> T2[T2 操作流程与示例]
    T2 --> T3[T3 取消与释放]
    T2 --> T4[T4 失败与恢复]
    T2 --> T5[T5 关闭次序]
    T3 --> T6[T6 集成与交付]
    T4 --> T6
    T5 --> T6
```

## 主控执行协议

1. 记录仓库根目录、起始 commit、已有修改、Rust 版本和可用 agent 槽位。使用 worktree 隔离并行写者。为每个 worktree 分配独立 `CARGO_TARGET_DIR`，首次依赖下载在 T1 完成。若槽位或内存不足，按 T3、T4、T5 顺序分批占用可用槽位，各任务的接口与写集保持一致。
2. 主控维护运行记录。每项记录任务 ID、轮次、负责人、worktree、基线 SHA、写集、状态、交付 SHA 或补丁、验证命令与退出码、审查结论和阻塞项。记录放在本次实施的工作区外，重启时先核对记录、实际 Git 状态和活动 agent。
3. 派发消息附设计链接和需求编号、任务正文、冻结接口、基线 SHA、独占写集、验证命令和预期断言。T1、T2 审查通过后，将可编译交付纳入集成基线，并从该基线派发下游。任何接口变更由主控记录影响并同步给依赖者。
4. Subagent 回传实际文件清单、commit 或补丁、运行的命令与结果、未验证事项以及是否更改合同。主控检查 diff 和测试证据，经独立审查后收拢。收到旧轮次交付时保留其证据，遇到返修优先交回原负责人。重新派发前确认旧写者退出或与新写区隔离。
5. 任务状态依次记为待派发、实施中、待审、暂验通过、已整合。失败项记录实际断言和修复负责人，完成受影响的定点验证后重新收拢。T6 主控统跑全量命令并据退出码记录终验。实施期间只在已有授权内创建提交与做集成，推送、发布和删除工作树另按实际授权执行。

本地 focused 命令统一使用 `--manifest-path "$F/Cargo.toml" --locked`。首次生成锁文件时执行 `cargo generate-lockfile --manifest-path "$F/Cargo.toml"`。以下测试中的等待使用统一的 10 秒上限。CPU 测试闸门用带 `recv_timeout` 的同步通道，报告开始的通知用 Tokio oneshot，所有断言之前保留可释放闸门的发送端。释放可通过发信号或 drop 发送端完成，避免断言失败后遗留无限阻塞线程。

## 任务 T1 · 独立消费者与资源清理

**写入**　`F/Cargo.toml`、`F/Cargo.lock`、`F/src/lib.rs`、`F/src/scratch.rs`。覆盖 R1、R2 和 R4 的清理部分。

- [ ] 创建独立消费者，使用下列 manifest。根 crate manifest、锁文件和源码纳入 diff 边界检查。

```toml
[package]
name = "qubit-operation-consumer"
version = "0.0.0"
edition = "2024"
rust-version = "1.94"
publish = false

[dependencies]
qubit-execution-services = { path = "../../../", version = "^0.11" }
qubit-operation = "=0.3.1"
tempfile = "3"
thiserror = "2"
tokio = { version = "^1.54", features = ["fs", "macros", "rt-multi-thread", "sync", "time"] }

[workspace]
```

- [ ] 在 `src/lib.rs` 声明私有 `scratch` 模块，冻结以下内部接口，`ScratchFile::path(&self) -> &Path` 由任务读取路径。

```rust
pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) fn register(
    scope: &qubit_operation::OperationScope,
    services: std::sync::Arc<qubit_execution_services::ExecutionServices>,
    path: std::path::PathBuf,
    fail_cleanup_once: bool,
) -> Result<qubit_operation::ResourceRef<ScratchFile>, BoxError>
```

- [ ] 实现 `register`。用 `scope.resource_scope(ResourceScopeOptions { capacity: 1 })` 创建作用域。用 `manage_with` 传入 `ScratchFile` 和共享策略，随后立即用 `resource.id()` 填入策略的 `OnceLock<ResourceId>`。对资源登记错误保留诊断，若类型不能直接转换为 boxed error，使用错误种类构造 `io::Error`。文件由后续 IO 创建，所以注册失败时无需回滚文件。
- [ ] 实现 `AsyncCleanup<ScratchFile>`。每次取得资源本体和策略的 `Arc`。测试注入开关用 `AtomicBool::swap(false, Ordering::AcqRel)` 消耗一次，返回带 `io::Error::other("injected cleanup failure")` 的 `Failed`。真实路径克隆路径进 `services.spawn_io(async move { tokio::fs::remove_file(path).await })`，在 IO future 中把 `ErrorKind::NotFound` 映射为成功。保留资源本体直至等待句柄完成。提交失败、句柄执行失败和删除失败均以 `CleanupStage::AsyncRelease`、真实资源 ID、诊断、原错误和资源本体构造 `CleanupOutcome::Failed`。成功后报告 `Released`。
- [ ] 生成 fixture 锁文件，运行 `cargo check --manifest-path "$F/Cargo.toml" --locked --lib`。预期退出码为 0，此阶段私有接口尚无消费者，可接受暂时的死代码诊断。将发布版解析结果、锁文件和编译证据交主控。若 registry 无法解析固定基线，记录 Cargo 错误，主控协调基线变更再重开接口。

## 任务 T2 · 业务操作、生命周期所有者与示例

**写入**　`F/src/lib.rs`、`F/src/flow.rs`、`F/src/owner.rs`、`F/src/main.rs`、`F/tests/happy_path.rs`。覆盖 R2、R3 的流程实现与 R5 的关闭实现。

- [ ] 增加 `happy_path` 测试并确认缺少公开 fixture 接口时失败。样本使用 `vec![1, 2, 3]`，断言 `Succeeded(6)`、`settlement.all_released()`、测试文件不存在并且服务最终终止。用多线程 Tokio 测试 runtime，临时目录由调用端持有，测试使用 CPU 和 IO。
- [ ] 提供下列 fixture 接口，`FlowError` 包含 `Register(BoxError)`、`Stopped`、`IoSubmit(ExecutionServicesSubmissionError)`、`CpuSubmit(ExecutionServicesSubmissionError)`、`IoTask(BoxError)` 和 `CpuTask(BoxError)`，来源通过 `thiserror` 保留。`FlowHooks::default()` 两字段分别为 `None` 和 `false`。

```rust
pub struct FlowHooks {
    pub cpu_enter: Option<Box<dyn FnOnce() -> std::io::Result<()> + Send>>,
    pub fail_cleanup_once: bool,
}

pub struct Owner {
    manager: qubit_operation::AsyncOperationManager,
    services: std::sync::Arc<qubit_execution_services::ExecutionServices>,
}

impl Owner {
    pub fn new(
        runtime: tokio::runtime::Handle,
        enable_cpu: bool,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>>;

    pub fn services(&self) -> &qubit_execution_services::ExecutionServices;

    pub fn submit(
        &self,
        path: std::path::PathBuf,
        bytes: Vec<u8>,
        hooks: FlowHooks,
    ) -> Result<
        qubit_operation::AsyncOperationHandle<u64, FlowError>,
        qubit_operation::AdmissionError,
    >;

    pub fn request_shutdown(
        &self,
        mode: qubit_operation::ShutdownMode,
    ) -> qubit_operation::AsyncShutdownHandle;

    pub async fn shutdown_services(&self);
}
```

  上述 `impl` 块为签名合同。接入时通过 `lib.rs` 公开 `Owner`、`FlowError` 和 `FlowHooks`。用 builder 创建 IO 域，`enable_cpu` 为真时添加单线程 CPU 域。 `submit` 调用 `try_submit(OperationOptions::default(), …)`，用 `SubmitError::reason()` 取出准入原因，丢弃未执行的 body。 `request_shutdown` 委派 manager。 `shutdown_services` 顺序调用服务的 `shutdown()` 和 `await_termination().await`。
- [ ] 在 `flow.rs` 实现异步 body。先检查停止信号，再登记资源。IO 任务捕获一个资源引用，在 Tokio IO 域用 `tokio::fs::write` 和 `tokio::fs::read` 得到数据。CPU 任务捕获另一份资源引用，在引用仍存活时调用可选的 `cpu_enter`，然后用 `bytes.iter().map(|byte| u64::from(*byte)).sum::<u64>()` 计算并释放引用。`cpu_enter` 出错时通过闭包正常返回释放引用。body 在两阶段的提交前检查停止，等待两个句柄时用以下结构。CPU 任务句柄支持 `IntoFuture`，如需显式 future 则调用 `std::future::IntoFuture::into_future`。分别保留提交错误和执行错误的阶段。

```rust
let bytes = tokio::select! {
    biased;
    _ = context.stop_requested() => return Err(FlowError::Stopped),
    result = io_task => result.map_err(|error| FlowError::IoTask(Box::new(error)))?,
};
```

- [ ] 在 `main.rs` 构建 runtime、临时目录与 `Owner`，提交样本后观察结果与结算。用显式变量保存生命周期所有者和 shutdown 句柄，每项异步等待用超时包住借用的等待 future。结果异常时仍保留后续结算流程。若结算有恢复句柄，逐个调用 `try_retry()` 并等待 `as_async().wait().await`，要求 `RecoveryPhase::Resolved`。重试前保持 IO 开放。如果重试仍失败，打印恢复诊断并以失败退出示例，禁止输出正常关闭成功。长期运行的应用须保留所有者供后续重试或移交恢复义务。结算和恢复均完成后请求 Drain 并等待 manager，再调用 `shutdown_services`。示例在全部完成后输出和值与文件已删除的状态。超时返回给仍持有 owner 的外层，外层输出已知快照并显式继续等同一关闭步骤，避免清理依赖被等待超时提前释放。
- [ ] 运行 `cargo test --manifest-path "$F/Cargo.toml" --locked --test happy_path` 和 `cargo run --manifest-path "$F/Cargo.toml" --locked`。预期测试无失败，示例显示和值 6 及文件已删除。主控审查捕获的引用和生命周期顺序后发布 T2 基线。

## 任务 T3 · 取消时仍持有资源

**写入**　`F/tests/cancellation.rs`。依赖 T2 的 `FlowHooks::cpu_enter`、`Owner::submit`。验证 R3。

- [ ] 测试 `stopped_outcome_precedes_release`。CPU hook 先发送已开始通知，随后等待闸门。收到通知后确认文件存在，从 operation handle 获取 observer，发送 `StopReason::UserCancelled`。等待 `OperationOutcome::Stopped`，保持闸门关闭。单次轮询结算 future，要求当下为 `Poll::Pending`。重新确认文件仍存在。打开闸门，等待同一 operation 的结算，应 `all_released()` 且文件消失。
- [ ] 测试 `dropping_outcome_wait_preserves_settlement`。同样等 CPU 通知。pin `handle.wait_outcome()` 后在一个 `std::future::poll_fn` 内单次 poll，记录 Pending，再退出该局部作用域释放等待 future。请求停止并丢弃 handle，释放闸门，从之前取得的 observer 等待结算并检查删除。对这两个用例均在断言后驱动 manager Drain 和执行服务终止。
- [ ] 运行 `cargo test --manifest-path "$F/Cargo.toml" --locked --test cancellation`。预期两个测试通过。报告 CPU 通知、停止结果、结算 Pending 和闸门释放后的证据来自哪些断言。

## 任务 T4 · 提交拒绝与清理恢复

**写入**　`F/tests/recovery.rs`。依赖 T2 的错误类型和 `FlowHooks::fail_cleanup_once`。验证 R4。

- [ ] 测试 `disabled_cpu_still_cleans_after_io`。以 `Owner::new(runtime, false)` 初始化，提交样本。匹配 `OperationOutcome::Failed(FlowError::CpuSubmit(ExecutionServicesSubmissionError::DomainDisabled { domain: ExecutionDomain::Cpu }))`，等待结算并确认文件已删除。测试在 IO 成功、CPU 拒绝的真实提交路径上运行。
- [ ] 测试 `failed_cleanup_retains_file_until_retry`。使用 CPU 域和 `fail_cleanup_once: true`，确认和值为 6，初次结算为 `RecoveryRequired`，回收项数量为 1 且文件存在。要求恢复快照中有实际资源 ID。从恢复句柄调用 `try_retry()` 并等待 `as_async().wait()`，断言快照阶段为 `Resolved`，文件已删除，初次报告仍为 `RecoveryRequired`。重试后再等待 Drain 和执行服务终止。
- [ ] 运行 `cargo test --manifest-path "$F/Cargo.toml" --locked --test recovery`，预期两个测试通过。交付时记录断言中使用的失败阶段与恢复状态。

## 任务 T5 · 有序关闭

**写入**　`F/tests/shutdown.rs`。依赖 T2 的关闭方法和 CPU hook。验证 R5。

- [ ] 测试 `drain_keeps_io_available_for_cleanup`。首个 operation 进入 CPU 闸门后请求 Drain。第二次 `submit` 应返回 `AdmissionError::Closed`且第二个路径从未创建。单次轮询 manager shutdown 等待，应保持 Pending。保持 CPU 闸门关闭并提交独立 IO 探针 `async { Ok::<(), std::io::Error>(()) }`，等待成功以证实门面仍可用。释放闸门，确认首个 operation 正常返回、清理完成、manager 完成关闭。最后关闭执行服务，断言 `services().is_terminated()`，再投递同样的 IO 探针，匹配 `ExecutionServicesSubmissionError::Rejected { domain: ExecutionDomain::Io, .. }`。
- [ ] 测试 `cancel_shutdown_waits_for_live_cpu_input`。首个 operation 进入 CPU 闸门后请求 Cancel，观察停止结果和文件仍存在。对借用的 shutdown 等待施加短超时，CPU 闸门始终关闭，要求超时且 shutdown 快照仍有未完成资源或操作。释放闸门后，用同一 shutdown 句柄重新等待成功。确认文件删除，再关闭执行服务。
- [ ] 运行 `cargo test --manifest-path "$F/Cargo.toml" --locked --test shutdown`，预期两个测试通过。记录关闭后拒绝和取消关闭续等的证据。

## 任务 T6 · 整合与终验

**写入**　`F/README.md`。主控在 T3–T5 同批交付均暂验后执行。验证 R1–R6。

- [ ] 核对文件收拢状态。用 `git status --short` 和相对实施基线的 diff 确认现有生产源码、manifest、锁文件、工作流和用户改动均未被任务改写。确认独立 fixture 包含锁文件。README 写明执行命令、预期和值、两个等待的语义、关闭次序和什么时候需要恢复处理。
- [ ] 顺序执行以下命令。使用独立 fixture 入口显式验证，根 crate 测试的 Cargo 进程不会自动运行独立 workspace。

```sh
F=tests/fixtures/operation_consumer
cargo fmt --all --manifest-path "$F/Cargo.toml" -- --check
cargo clippy --locked --manifest-path "$F/Cargo.toml" --all-targets -- -D warnings
cargo test --locked --manifest-path "$F/Cargo.toml"
cargo run --locked --manifest-path "$F/Cargo.toml"
cargo test --locked --all-targets
cargo test --locked --doc
git diff --check
```

- [ ] 验收门槛为上述命令全部退出 0、fixture 七个场景通过、示例和值为 6 且清理与关闭均完成、根 crate 原回归通过。首次失败交回对应任务，记录失败命令、基线和退出码，以修订基线重跑受影响验证。整理最终报告，列出各任务暂验状态、整合 SHA 或补丁位置、真实联调结果及未验证项。

## 需求覆盖

| 设计要求 | 实施任务 | 最终证据 |
| --- | --- | --- |
| R1 独立消费者与兼容性 | T1、T6 | 独立锁文件、根 crate diff 边界、根测试 |
| R2 跨域业务结果与异步清理 | T1、T2、T6 | 和值、结算、文件删除 |
| R3 取消和资源仍被使用 | T2、T3 | CPU 闸门、停止结果、observer 和结算顺序 |
| R4 拒绝、清理失败与恢复 | T1、T2、T4 | 原始拒绝来源、恢复句柄、重试后移除 |
| R5 所有者有序关闭 | T2、T5 | Drain、Cancel、超时后续等、两层准入 |
| R6 确定性验收 | T2–T6 | 通知与闸门、七个场景、完整命令输出 |
