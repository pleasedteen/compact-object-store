# 单机 HTTP 对象库（TypeScript / Node.js）

一个面向显微影像块工作流的**单机、零外部依赖**对象存储：状态（清单）与内容（段文件）
全部保存在本机磁盘。支持同一对象多版本**并行断点续传**、按版本读回、版本删除、在线
空间回收，以及强杀重启后的崩溃恢复。

## 为什么这样设计

- **分块（chunk）= 256 KiB**，是上传确认、冲突检测、续传查询的最小单位。
- **段文件（segment）把许多分块按真实字节长度密集回填（dense packing）**：
  每个分块写在段内当前已打包字节的末尾偏移上，短尾块（1～8 KiB）只占自身
  字节，不会浪费一整个 256 KiB 槽位；段长即其中各分块长度之和。
  - 普通写入段每段最多 10 块（全满时 2.5 MiB），按实际写入字节增长，不预占。
  - 回收（GC）目标段每段最多 8 块（全满时 2 MiB），同样按真实长度计账。
  - 分块数上限（而非固定槽位）保证“256 KiB 正文 + 1～8 KiB 尾部”的版本在
    每段内只打包 5 个版本，被在途下载钉住的旧段也保持很小。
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

在线执行，不阻塞并发上传/下载。回收先快照并复制所有存活引用到密集的 GC
段；复制窗口内新确认的分块（例如中间仍有空洞、却先确认了短尾块的上传）
会被 drain 扫描收敛进同一批目标段；随后在一个临界区里原子切换清单、解除
旧段链接，并再持久化一次清单使 `liveSegments` 与磁盘上仍有目录项的段一致。
即使在“切换已提交、旧段已 unlink、第二次清单写入前”的窗口被强杀，重启也会
跳过缺失的段路径并以清单中的新引用为准恢复。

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
| 128×(256 KiB 正文 + 1～8 KiB 尾)、每四留一、检查点 ≤10 MiB / ≤32 文件（含临时文件与已删但打开的文件）、回收后强杀仅补缺块即发布 | `organize > meets the 10 MiB / 32-file checkpoint ...` |

故障夹具（下载挂起门控、GC 延迟、SIGKILL）详见 `tests/fixtures/README.md`。
