# ExecutionServices 与 rs-operation 组合重构设计

## 1. 范围与决策

本次重构将跨执行域业务流程中的资源所有权、取消观察和结算移到应用持有的 operation manager。第一阶段在 `tests/fixtures/operation_consumer/` 建立独立消费者，验证一条真实的 IO → CPU → IO 流程。消费者包含可运行示例和确定性的集成测试。以当前仓库的 `qubit-execution-services` `^0.12` 和 `qubit-operation` 0.3.1 公共接口为设计基线，采用 Rust 2024 和仓库固定的 Rust 1.94.0。

[执行服务的生命周期约定](../src/execution_services.rs#L45)说明，关闭准入后，已接受任务发起的新提交仍可能被拒绝。取消后的异步清理也需要存活的驱动者。单独等待任务句柄可以观察任务结果，`await_termination()` 可以观察整个执行服务终止。跨任务资源何时可以释放、清理是否成功，需要业务操作提供自己的证据。

| 方案 | 代价与适用条件 |
| --- | --- |
| 应用层组合，第一阶段采用 | manager 管理操作和清理。现有门面承担实际任务调度。可通过消费者验证生命周期和部署成本，库 API 与运行时依赖无需随实验升级。 |
| 面向单个执行域的外部 operation 适配 | 适配器需实现 `PreparedExternalOperation` 和 `OperationControl`，保留绑定、激活、取消、输入释放和最终结算的独立证据。待多个消费者出现相同需求时另行设计。 |
| 以 operation manager 重做门面 | 需要同时重建各域的准入、排队、调度和停止语义。当前动机集中于业务资源的生命周期，整体迁移成本较高。 |

**R1 兼容性。** 生产 crate 的源码、Cargo manifest、锁文件、四域公共 API 以及既有关闭语义保持原样。消费者使用路径依赖接入当前执行服务，锁定发布版 `qubit-operation` 0.3.1 并独立提交 fixture 锁文件。Tokio 直接依赖沿用主 crate 的 1.54 版本线。通过普通仓库 checkout 和 Cargo registry 即可构建 fixture。示例运行时采用 Tokio 多线程 runtime 并启用 IO 和 CPU 两域。operation manager 自有 worker 和清理调度，示例的 Tokio 文件操作统一在执行服务 IO 域执行。

## 2. 正常路径与资源所有权

**R2 跨域执行。** 示例对样本字节计算 `u64` 字节和。调用者创建并持有独立临时目录，给每次操作一个目录内的专用文件路径。operation body 在启动 IO 前创建容量为 1 的 `ResourceScope`，通过 `manage_with` 登记拥有该路径的 `ScratchFile` 和异步清理策略。路径有唯一用途，目录与 runtime 由外层持有至结算及 shutdown 完成。正常结束后显式检查文件已删除。

1. 通过 `AsyncOperationManager::try_submit` 注册 operation body。body 用 `spawn_io` 写入样本文件。IO 任务持有自己的 `ResourceRef<ScratchFile>`，并将读取的字节交给 operation body。
2. body 用 `submit_tracked_cpu_callable` 提交字节和计算。CPU 闭包捕获独立的资源引用，并持有至计算或主动退出结束。示例用借用标记模拟 CPU 域在执行期对文件资源的依赖，字节数据已由 IO 读入内存。
3. body 返回标量或业务错误。manager 结束资源作用域，等待全部借用释放，随后执行已登记的清理策略。清理策略用 `spawn_io` 删除文件并异步等待该句柄，确认成功或 `NotFound` 后报告 `Released`。
4. 观察者通过 `wait_outcome()` 读取类型化结果，再通过 `wait_settlement()` 获取 `SettlementReport`。报告的 `all_released()` 用于确认清理结束。返回值使用标量，避免调用方因为持有结果中的资源引用而阻塞自己的结算等待。

```mermaid
flowchart LR
    App[应用生命周期所有者] --> Manager[AsyncOperationManager]
    App --> Services[ExecutionServices]
    Manager --> Body[业务操作]
    Body --> Scope[ResourceScope]
    Body --> IO[IO 写入与读取]
    Body --> CPU[CPU 计算]
    IO --> Scope
    CPU --> Scope
    Scope --> Cleanup[最后一个引用释放后调度清理]
    Cleanup --> Delete[IO 删除文件]
    Delete --> Report[操作结算报告]
```

## 3. 取消、失败与关闭

**R3 取消与释放。** body 在提交下一阶段前检查停止状态，并用 `tokio::select!` 监听 `OperationContext::stop_requested()` 与任务结果。停止分支返回错误，由 operation 的停止状态决定最终 `OperationOutcome::Stopped`。丢弃等待句柄允许已接受的任务继续退出，资源由任务捕获的引用保护。回归测试在 CPU 已开始且持有引用时请求停止，验证停止结果可以先到，文件仍存在且结算保持等待。释放 CPU 测试闸门后才允许结算成功。另测取消结果等待后仍可从独立 observer 观察结算。测试闸门用于确定顺序，生产样例的 CPU 计算直接执行。

**R4 错误与恢复。** manager 拒绝提交时 body 未接管资源，也未创建文件。IO/CPU 提交拒绝和任务执行失败保留阶段和错误来源，已登记的资源仍进入清理。异步删除拒绝、任务失败或删除异常返回 `CleanupOutcome::Failed`，连同资源本体、真实 `ResourceId` 与诊断交还 operation。由于资源 ID 在登记后才产生，fixture 的清理策略以 `OnceLock<ResourceId>` 保存该值，登记成功后立即填入，期间无 await 或向执行域提交。测试用删除前注入的一次失败验证 `RecoveryRequired`、恢复句柄和文件仍在。恢复所有者用 `RecoveryHandle::try_retry()` 显式发起重试，等待尝试结果并验证删除，初次结算报告作为历史证据保留。演示只执行一次显式重试，环境异常仍导致返回失败。

**R5 关闭顺序。** 生命周期所有者位于被管理任务之外。优雅关闭时先关闭 manager 的新操作准入，已接受流程继续使用 IO 和 CPU。等待已接受操作结算，有恢复义务时趁 IO 可用完成恢复，再等待 manager 的 Drain shutdown。随后调用执行服务 `shutdown()`，等待 `await_termination()`，最后释放 runtime 和临时目录。取消关闭时对 manager 请求 `ShutdownMode::Cancel`，其余等待遵循同一资源顺序。若等待超时，报告未解决的操作和资源，保留所有者以供续等。本示例通过 manager 请求取消，执行服务保持运行。执行服务直接强停仍按原契约运行，若同域清理提交被拒绝，应报告恢复义务。强停期间，被中止的 Tokio future 可能已经把文件操作交给阻塞线程。把强停接入本方案之前，需要为底层文件操作另行证明完成，才能据此确认文件可释放。运行中的同步任务通过返回或合作停止释放引用。

## 4. 实施验收

**R6 可重复验证。** 独立 fixture 测试覆盖正常路径、已运行 CPU 上的取消、子任务提交失败、一次清理失败后的重试及优雅关闭。通过单向通知和闸门构造竞态，使用超时保护挂起测试，禁止依靠 sleep 或事件到达概率判定顺序。检查项包括类型化结果、文件存在性、结算状态、恢复句柄、关闭期间执行服务仍接受清理，以及关闭完成后拒绝新任务。各测试使用独立 runtime、manager、执行服务和临时目录。用显式 fixture manifest 运行测试与示例，根 crate 运行原回归。第一阶段以此验证组合方案，通用外部适配器及发布改动留作独立决策。

源码依据包括 [执行域生命周期](../src/execution_services/lifecycle.rs#L97)、[提交入口](../src/execution_services/submission.rs#L268)、[应用持有执行服务的既有案例](../tests/fixtures/ioc_application_consumer/src/managed_execution_services.rs) 和工作区 `rs-operation/tests/v03_lifecycle_tests.rs` 中的停止、资源引用和恢复测试。
