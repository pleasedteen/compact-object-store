# 本地故障夹具（Local Fault Fixtures）

本目录存放测试与故障注入相关的本地夹具。它们全部是**单机、确定性**的，不依赖
外部服务，也不会在生产启动时启用。

## 1. 不可压缩影像块数据

`scripts/generate-fixture-data.mjs` 生成 128 个各 512 KiB 的高熵（不可压缩）二进制块：

```bash
npm run test:data
```

输出位于 `tests/fixtures/data/`：

- `payloads/block-000.bin … block-127.bin`：每个恰好 512 KiB，内容由
  `sha256(seed:counter)` 链式生成，熵接近随机，无法被压缩。
- `manifest.json`：记录每个块的大小、种子、sha256，以及整体摘要。

测试套件里的 `makePayload(seed, size)`（见 `tests/helpers/client.ts`）使用完全相同的
构造方式，因此内存中的上传内容与磁盘夹具逐字节一致，可直接做下载比对。

## 2. 下载挂起门控（hold / resume / abort）

回收（reclaim）需要在“一笔下载停在半途”时仍能完成并正确计账。真实的 TCP 背压取决于
操作系统套接字缓冲，不可移植也不稳定。因此服务端内置了一个**仅测试用**的门控：

- 只有当环境变量 `FAULT_INJECTION=1` 时才启用；生产环境不设置该变量，相关路由返回 404。
- 在下载 URL 上附加 `?hold=<token>&afterBytes=<n>`，服务端发送恰好 `n` 字节后在下载
  循环内部挂起，同时继续持有该下载引用到的段文件（保持 fd 打开）。
- 通过 `POST /__fault/hold/resume?token=<token>` 放行，或
  `POST /__fault/hold/abort?token=<token>` 中止。
- `GET /__fault/hold/status?token=<token>` 返回 `{"waiting": true|false}`，供测试
  确定性地轮询“门控已挂起”的瞬间，无需固定 sleep。

测试辅助 `StoreClient.pausedDownload(...)` 封装了上述流程，并保证恢复后拿到的内容与
完整下载逐字节一致；其返回对象额外带出 `token` 以便轮询状态。`tests/setup.ts` 与派生
服务的 `spawnServer` 都会设置 `FAULT_INJECTION=1`。

### 2.1 `/stats` 三窗口门控（仅统计核对命令使用）

`scripts/verify-stats.mjs`（`npm run verify:stats`）在三个精确窗口挂起操作，以便独立
核对 `/stats` 与目录文件、打开句柄的实际长度：

- `WRITE_EXTEND_HOLD_TOKEN=<token>`：在 `SegmentManager.writeAt` 中，分块字节已写入
  （段文件在内核中已扩长，`stat/fstat` 可见新长度）之后、`fsync` 与缓存长度刷新之前
  挂起一次（每进程至多一次）。用同一个 `/__fault/hold/resume?token=<token>` 放行。
- `MANIFEST_RENAME_HOLD_TOKEN=<token>`：在 `Manifest.persist` 中，`manifest.json.tmp`
  已写完、fsync、关闭之后，`rename` 覆盖 `manifest.json` 之前挂起一次；仅当旧
  `manifest.json` 已存在（即这是一次替换而非首次创建）时触发，保证窗口内确有两份清单。
- 场景“旧段已取消链接、下载仍暂停”直接复用上面的下载挂起门控 + 删除 + `POST /reclaim`
  制造，不需要新的写入门控。

核对脚本不读服务内部状态：目录侧用递归 `stat` 量所有常规文件，句柄侧扫描
`/proc/<server-pid>/fd` 中指向 `<dataDir>/segments/seg-*.dat (deleted)` 的 fd 并
`stat('/proc/<pid>/fd/<n>')` 取打开 inode 的真实长度，再与 `/stats` 的五个字段逐一对账。

## 3. 回收延迟与强杀

- 环境变量 `GC_COPY_DELAY_MS=<毫秒>` 会在回收的每个分块复制后注入延迟，把复制窗口拉宽，
  便于在“回收进行中”确认新字节、再发送 `SIGKILL`。
- `tests/helpers/client.ts` 的 `spawnServer` 把服务作为独立操作系统进程启动，测试用
  `SIGKILL` 模拟强杀（没有优雅关闭、没有任何内存状态残留），随后重新拉起同一数据目录，
  验证崩溃恢复。
