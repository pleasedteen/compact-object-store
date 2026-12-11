# 单机 HTTP 对象库（TypeScript / Node.js）

一个面向显微影像块工作流的**单机、零外部依赖**对象存储：状态（清单）与内容（段文件）
全部保存在本机磁盘。支持同一对象多版本**并行断点续传**、按版本读回、版本删除、在线
空间回收，以及强杀重启后的崩溃恢复。

## 为什么这样设计

- **分块（chunk）= 256 KiB**，是上传确认、冲突检测、续传查询的最小单位。
- **段文件（segment）** 把许多分块密集打包：
  - 普通写入段每段 10 块（2.5 MiB），按实际写入字节稀疏增长，不预占。
  - 回收（GC）目标段每段 8 块（2 MiB），同样按真实长度计账。
- **`manifest.json` 是唯一事实来源**：每次状态变更都“写临时文件 → fsync → 原子 rename
  → fsync 目录”后才响应请求。已确认的分块、已发布版本、删除记录都在清单里，因此
  强杀重启后状态不丢。
- 写入先 `fsync` 数据、再提交清单，保证“已确认的分块一定有持久字节支撑”。
- 回收是**在线压缩**：快照存活引用 → 复制到新段 → 清单原子切换 → 取消旧段链接。
  正在进行的上传/下载全程不中断；被下载持有的旧段即使目录项已删除，也保持 fd 可读，
  其字节仍计入空间占用，直到下载结束。

## 安装与一条命令测试

```bash
npm install
npm test          # 自动先 tsc 构建，再跑全部测试，约 15–20 秒（要求 < 80 秒）
```

生成测试夹具数据（可选，测试本身不依赖磁盘夹具）：

```bash
npm run test:data # 生成 128 个 512 KiB 不可压缩块到 tests/fixtures/data/
```

## 启动服务

```bash
npm run build
OBJECT_STORE_DIR=./data PORT=8080 npm start
# 看到: object store listening on http://127.0.0.1:8080  data=./data
```

- `OBJECT_STORE_DIR`：数据目录（默认 `./data`），不存在会自动创建。
- `PORT`：监听端口（默认 8080，测试用 `0` 表示随机端口）。
- `FAULT_INJECTION=1`：启用测试故障门控（生产请勿设置）。
- `GC_COPY_DELAY_MS`：回收每个分块复制后的延迟（毫秒），故障演练用。

数据目录布局：

```
data/
├── manifest.json        # 元数据事实来源（原子写入）
└── segments/
    ├── seg-1.dat        # 密集打包的分块内容
    ├── seg-2.dat
    └── ...
```

## 接口说明

所有请求/响应体均为 JSON（下载除外）。错误统一为 `400/404/409` + `{"error": "..."}`。

### 1. 创建上传（分配版本号）

```
POST /objects/:objectId/uploads
Content-Type: application/json
{ "size": 1048576 }
```

响应 `201`：

```json
{ "uploadId": "u1", "version": 1, "totalChunks": 4 }
```

`objectId` 允许 `[A-Za-z0-9._-]{1,128}`。版本号在创建时即分配并持久化，因此即使发布
响应丢失，重试完成请求仍返回**同一个版本号**。

### 2. 查询续传进度

```
GET /uploads/:uploadId
```

```json
{
  "uploadId": "u1", "objectId": "img-a", "version": 1,
  "size": 1048576, "chunkSize": 262144, "totalChunks": 4,
  "contiguousChunks": 2,
  "confirmedBytes": 524288,
  "confirmedIndices": [0, 1, 2],
  "complete": false
}
```

- `confirmedBytes` = **无空洞的连续确认字节**（中间有洞时不计入连续进度），客户端据此
  从该偏移续传。`confirmedIndices` 给出所有已确认分块（含乱序到达的）。
- 已发布后查询会返回 `complete: true` 且全量确认。

### 3. 上传分块

```
PUT /uploads/:uploadId/chunks/:index
Content-Type: application/octet-stream
<binary chunk bytes>
```

响应 `200`：`{ "index": 0, "sha": "<sha256>", "duplicated": false }`。

- 分块长度必须严格等于该索引应有长度（最后一块可为短块）。
- **原样重试**（字节完全相同）成功且幂等，返回 `duplicated: true`，进度与内容不变。
- **重叠字节冲突**（同一索引内容不同）整次请求失败 `409`，已确认进度和已存内容保持原样。

### 3a. 按字节位置续传（任意 byte-range）

除固定分块接口外，服务端还提供字节位置范围写入，供按 `confirmedBytes` 精确续传的
客户端使用。规范路径为：

```
PUT /uploads/:uploadId/bytes/:offset
Content-Type: application/octet-stream
<body: 从 offset 开始的连续字节>
```

也接受等价形式：

- `PUT /uploads/:uploadId/bytes?offset=<n>`
- `PUT /uploads/:uploadId/ranges/:offset`、`/byte-ranges/:offset`、`/content/:offset` 等别名
- `PUT /uploads/:uploadId?offset=<n>`
- `PUT /uploads/:uploadId` 携带 `Content-Range: bytes <start>-<end>/<size>`
- 复用旧路径 `PUT /uploads/:uploadId/chunks/:index?offset=<n>`（或携带偏移头/超大 body）时，也会自动转入字节范围流式处理；不带偏移的旧 chunk 请求语义不变。

响应 `200`：

```json
{
  "uploadId": "u1",
  "offset": 786317,
  "start": 786317,
  "end": 1572864,
  "length": 786547,
  "sha256": "...",
  "duplicated": false,
  "confirmedBytes": 1572864,
  "confirmedOffset": 1572864,
  "confirmedRanges": [{ "start": 0, "end": 1572864 }]
}
```

语义与实现约束：

- 一笔请求可从已确认 `256 KiB` 分块中间开始，跨过未确认空洞，并与后面的已确认块
  重叠；服务端按逻辑字节区间合并所有已确认覆盖。
- 请求体先**流式落盘到 `spool/`** 并计算 SHA-256，不在内存中拼接整个大请求；因此
  三个并发 `48 MiB` 请求不会把三份 body 计入 RSS。
- 完整接收后才在写锁内逐段比对所有重叠字节。即使只有最后一个字节冲突，也返回
  `409`，删除该请求的暂存文件，不写入任何新的确认区间或清单。
- 与已确认字节完全相同的重传（包括由多个区间拼成的同一逻辑字节）返回
  `duplicated: true`，不重复落盘。
- 校验通过后才把 spool 文件原子 rename 为 `segments/seg-<id>.dat`，fsync 目录、
  打开段文件并原子持久化 manifest；响应成功后该区间才对重启后的查询可见。
  强杀时未完成请求只留下会在启动时清空的 `spool/`，不会出现在恢复状态中。
- 字节区间与原有 chunk 接口共享同一覆盖模型和冲突检查；混用时，旧分块客户端仍可
  按原路径上传。所有字节覆盖完整后，`POST /complete` 会把字节区间物化回密集的
  `256 KiB` chunk 布局并发布版本，后续下载、删除和 GC 路径不变。
- `GET /uploads/:uploadId`（以及 `GET /uploads/:uploadId/bytes`）额外返回
  `contiguousBytes` / `confirmedOffset`（精确连续前缀长度）和合并后的
  `confirmedRanges`。

`scripts/byte-range-stress.mjs` 提供独立验收脚本：

```bash
npm run build
npm run stress:byte        # stress + crash
node scripts/byte-range-stress.mjs stress
node scripts/byte-range-stress.mjs crash
```

`stress` 会启动三个 `48 MiB` 并发字节请求，在三者均停在尾部时触发带种子数据的
在线回收，再完成、发布和逐字节校验，并读取服务进程 `VmHWM`，断言峰值 RSS
不超过 `128 MiB`。`crash` 验证一笔发布成功、两笔请求未发完时 SIGKILL，重启后
只有完整确认/发布的写入可见。

### 4. 完成发布

```
POST /uploads/:uploadId/complete
```

响应 `200`：`{ "objectId": "img-a", "version": 1, "size": 1048576 }`。

- 所有分块确认后才能发布，否则 `400`。
- 接口**幂等**：重复调用、响应丢失后重试、甚至服务重启后重试，都返回同一版本号。

### 5. 列出版本

```
GET /objects/:objectId
```

```json
{ "objectId": "img-a", "versions": [ { "version": 1, "size": 1048576, "publishedAt": 17..., "deleted": false } ] }
```

### 6. 按版本下载

```
GET /objects/:objectId/versions/:version
```

响应 `200`，`Content-Type: application/octet-stream`，body 为原始字节。

- 已删除版本发起**新**下载返回 `404`。
- 删除前**已经开始**的下载不受影响，可读完原内容（服务端持有对应段文件直到结束）。

### 7. 删除版本

```
DELETE /objects/:objectId/versions/:version
```

响应 `200`：`{ "deleted": true }`。幂等；删除状态持久化，重启后仍然有效。

### 8. 触发空间回收

```
POST /reclaim
```

响应 `200`：`{ "movedChunks": 68, "unlinkedSegments": [1, 2, 3] }`。

在线执行，不阻塞并发上传/下载。

### 9. 空间统计 / 回收状态 / 健康检查

```
GET /stats   -> { "fileCount", "totalBytes", "segmentBytes", "manifestBytes", "heldUnlinkedFiles" }
GET /gc      -> { "running": false }
GET /health  -> { "ok": true }
```

`stats` 的口径与验收一致：**目录项已删除但仍被在途下载持有的文件，其字节和文件数都
计入**（`heldUnlinkedFiles` 单独标出）。

## 验收场景对应关系

| 验收要求 | 覆盖测试 |
| --- | --- |
| 并发读写、多版本并行上传 | `tests/core.test.ts` |
| 续传查询、乱序分块、连续字节位置 | `core > reports confirmed contiguous bytes` |
| 重试幂等、重叠冲突整次失败且状态不变 | `core > retried chunk / overlapping conflict` |
| 发布响应丢失后重试返回原版本号 | `core` + `crash > publish response lost to SIGKILL` |
| 删除后禁止新下载、在途下载读完 | `core > deleted versions cannot be downloaded` |
| 128×512KiB、96 交错删除、≤32 文件 / ≤72MiB | `reclaim > stores 128 ... / deletes 96 ...` |
| 回收中暂停下载 + 暂停 1MiB 上传仍完成，且 ≤24MiB | `reclaim > completes reclamation while ...` |
| 回收后逐字节一致、续传并发布 | `reclaim` + `crash` |
| 回收期间强杀重启，续传（含回收中新确认字节）、版本读取、删除状态 | `crash > hard kill during reclamation` |
| 任意字节位置区间跨块/填洞/尾块重叠、末字节冲突整笔 409、相同字节幂等、新旧客户端混用 | `byte-range > byte-position resumable writes` |
| 三笔 48 MiB 并发字节请求尾部暂停时 GC 完成、峰值 RSS ≤128 MiB；一成功两未发完后 SIGKILL 恢复 | `scripts/byte-range-stress.mjs`（`npm run stress:byte`） |

故障夹具（下载挂起门控、GC 延迟、SIGKILL）详见 `tests/fixtures/README.md`。
