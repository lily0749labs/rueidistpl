# Changelog

本项目的重要变更都会记录在此文件中。版本号遵循 [Semantic Versioning](https://semver.org/)。

## [Unreleased]

## [0.2.0] - 2026-11-30

### Fixed

- `Cache.GetWithTTL` 原子返回对象和 Redis key 的毫秒 TTL，不再返回客户端缓存 TTL。
- `Array.LastItems` 跳过空槽，保留合法零值和 JSON null。
- 修复命名空间首个 hash tag 为空 `{}` 时组合 key 跨 Slot 的问题；普通命名空间的键名保持不变；这类特殊命名空间升级时需迁移已有数据。

### Changed

- 增强分布式安全能力：锁默认 `KeyMajority` 从 1 调整为 2，校验租约配置；延迟队列调度、移除和清理同时维护处理中状态。
- Go 最低版本升级到 1.26.0，更新直接及间接依赖。
- `DeleteEach`/`ExistsEach` 按最多 512 个命令分块执行，减少中间结果分配，并在 context 取消后停止发送剩余分块。

### Added

- `LockFenced`/`TryLockFenced`、`WithLock`/`WithFencedLock` 和 `ErrLockLost`，支持 fencing token 与锁丢失检测。
- `Idempotency.Run` 自动续租、成功后重置完整去重 TTL，以及 `ErrIdempotencyLeaseLost`。
- DelayQueue `Claim`/`Ack`/`Nack`/`Extend`、可见性超时与旧 token 防护；旧 `Poll` 保留至多一次语义。
- 完善单元、模糊、集成测试和核心/Redis 8 示例；固定静态分析及漏洞检查工具版本。
- 排行榜 `Page` 接口，单页最多 1000 项，校验偏移、页大小及下标溢出。
- 缓存 TTL、数组空槽、组合 key、排行榜分页和批量操作边界的回归测试。

### 升级说明

- 最低 Go 版本从 1.25.0 提升到 1.26.0。
- 分布式锁默认 `KeyMajority` 从 1 调整为 2；升级前统一检查所有锁使用方的配置。需要保留原配置时，显式设置 `LockerOption.KeyMajority: 1`，并评估 Redis 故障转移时的互斥风险。
- `Cache.GetWithTTL` 现在返回 Redis 服务端 TTL，精度为毫秒，且需要 `EVALSHA`/`EVAL` 权限。
- 命名空间首次出现的花括号为空 `{}` 时，Ranking、DelayQueue 等组合结构的键名会变化；使用这类命名空间的项目需按 `Keys()` 返回的键名迁移已有数据。

## [0.1.1] - 2026-08-23

### Changed

- 优化客户端配置与依赖，整理发布文档。

## [0.1.0] - 2026-08-23

### Added

- 首次公开发布。
- 提供 Rueidis 客户端、统一 key 前缀、JSON 编解码、客户端缓存和分布式锁封装。
- 支持常用 Redis 数据结构、Stream、Pub/Sub、幂等控制和轻量延迟队列。
- 支持 Redis 8 的 JSON、TimeSeries、Vector Set、概率结构，以及 Redis 8.8+ Array。
- 提供跨 Cluster Slot 的逐 key 删除和存在性检查，以及组合结构的 hash tag 管理。

[Unreleased]: https://github.com/lily0749labs/rueidistpl/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/lily0749labs/rueidistpl/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/lily0749labs/rueidistpl/releases/tag/v0.1.1
[0.1.0]: https://github.com/lily0749labs/rueidistpl/releases/tag/v0.1.0
