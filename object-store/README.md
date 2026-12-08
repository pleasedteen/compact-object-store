# 单机 HTTP 对象库（TypeScript / Node.js）

一个面向显微影像块工作流的**单机、零外部依赖**对象存储：状态（清单）与内容（段文件）
全部保存在本机磁盘。支持同一对象多版本**并行断点续传**、按版本读回、版本删除、在线
空间回收，以及强杀重启后的崩溃恢复。除整块上传外，还支持**从指定已发布版本发起派生
上传**：客户端只提交需要覆盖的字节区间（如 4 KiB 补丁），发布后仍走按版本下载接口
读取完整影像，未覆盖区间继承原版，原版字节保持不变；区间以稠密字节段紧凑存储，
8 MiB 原版派生 8 个各改 4 KiB 的版本、删除原版并回收后，存储文件总长仍 ≤ 9 MiB。

## 为什么这样设计

- **分块（chunk）= 256 KiB**，是上传确认、冲突检测、续传查询的最小单位。
- **段文件（segment）** 把许多分块密集打包：
  - 普通写入段每段 10 块（2.5 MiB），按实际写入字节稀疏增长，不预占。
  - 回收（GC）目标段每段 8 块（2 MiB），同样按真实长度计账。
  - 派生上传的 4 KiB 级覆盖区间存放在**稠密字节段**中，区间按真实字节连续追加，
    不占用 256 KiB 槽位；清单用 `byteSegments` 标记这类段，重启后按文件长度恢复游标。
- **派生（derived）= 基版本分块引用快照 + 有序区间 overlay**：创建派生会话时冻结
  基版本的 `ChunkRef[]`（及链式 overlay），未覆盖区间共享原版物理块；发布时部分覆盖
  走 overlay 拼接，整分块被完整覆盖则物化为新的完整分块引用，使旧块可被回收。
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
npm test          # 自动先 tsc 构建，再跑全部测试，本机约 25–35 秒（要求 < 80 秒）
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

### 4.5 派生上传：从已发布版本发起，只提交覆盖区间

派生上传复用同一套 uploadId / 续传 / 完成发布机制，但会话锚定一个**已发布的基版本**，
镜像尺寸与分块几何完全继承基版本；客户端只 PUT 要覆盖的**字节区间**，其余字节在发布
时继承基版本的分块引用（写时共享，不复制整版）。

#### 4.5.1 创建派生会话

```
POST /objects/:objectId/derived-uploads
Content-Type: application/json
{ "baseVersion": 1 }
```

响应 `201`（版本号在创建时即分配并持久化，与普通上传共用全局版本序列）：

```json
{
  "uploadId": "u10", "version": 2, "baseVersion": 1, "objectId": "slide",
  "size": 8388608, "totalChunks": 32, "chunkSize": 262144, "derived": true
}
```

- 基版本不存在或已删除 → `404`；`baseVersion` 非法 → `400`。
- 等价写法：`POST /objects/:objectId/uploads`，body 为 `{ "baseVersion": 1 }`
  （不带 `size`）。
- 创建时会把基版本的分块引用（以及链式派生的 overlay 链）快照进上传记录，因此**基版本
  随后被删除、甚至经历回收，已创建的派生会话仍可正常发布**；强杀重启后同一 `uploadId`
  与已确认区间都在。

#### 4.5.2 提交要覆盖的字节区间

```
PUT /uploads/:uploadId/intervals/:offset
Content-Type: application/octet-stream
<interval bytes>
```

- `:offset` 是区间在完整影像中的全局字节偏移；body 长度即区间长度
  （如 `offset=1048576+4096`、body 4096 字节，表示覆盖第 4 个 256 KiB 分块内的 4 KiB）。
- 区间必须落在 `[0, size)` 内；同一会话内已确认区间不得重叠（重叠 → `409`）。
- 同一 `(offset, length)` 的**字节相同重试**幂等，返回
  `{ "offset": ..., "len": ..., "sha": "...", "duplicated": true }`；
  同区间不同内容 → `409` 且已确认状态不变。
- 区间字节写入**稠密字节段**（按真实字节连续打包，不占 256 KiB 槽位）并 fsync，
  再原子提交清单。别名路由 `PUT /uploads/:id/ranges/:offset` 与
  `PUT /uploads/:id/bytes/:offset` 等价。
- 普通（整块）上传会话调用区间接口 → `400`。

`GET /uploads/:uploadId` 对派生会话额外返回：

```json
{ "derived": true, "baseVersion": 1, "complete": false,
  "intervals": [ { "offset": 1052672, "len": 4096, "sha": "..." } ],
  "confirmedIntervalBytes": 4096 }
```

客户端据此在重启/响应丢失后只重放未确认的区间（已确认区间的原样重试也是幂等的）。

#### 4.5.3 发布与读取

```
POST /uploads/:uploadId/complete
```

发布时服务端编译出版本记录：

- 未覆盖的逻辑分块直接沿用基版本快照的 `ChunkRef`（与其他派生共享同一物理块）；
- 部分覆盖 / 跨块区间成为有序 `overlays`，下载时在基块字节上按区间拼接；
- 若某个区间（或同会话若干相邻区间的并集）**完整覆盖一个逻辑分块**，发布时把该分块
  物化为本版本自有的完整分块引用——被取代的旧基块不再被任何存活版本或未完成派生引用，
  下次回收即可释放。

之后读取完全沿用第 6 节的 `GET /objects/:objectId/versions/:version`，响应体就是
拼接覆盖后的**完整影像**，客户端无需感知 overlay。基版本自身的字节与引用始终不变；
删除基版本后对基版本的新下载仍返回 `404`，而所有派生版本（含删除前已创建、尚未发布
的会话）不受影响。

#### 4.5.4 存储预算验证

`tests/derived.test.ts` 的验收场景：8 MiB（32 × 256 KiB）高熵原版，派生 8 个版本，
每个版本在不同分块（chunk 0..7）内改 4 KiB。发布后目录总长度约 **8.07 MiB**；
删除原版并 `POST /reclaim`（回收复制 32 个共享基块 + 8 个区间，unlink 旧段
`[1..5]`）后约 **8.06 MiB**，两次测量均 ≤ 9 MiB（`9 * 1024 * 1024`），
且 8 个派生版本逐字节一致。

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
| 从已发布版本发起派生、只提交区间、未覆盖继承、原版不变 | `derived > session, intervals and inheritance` |
| 区间幂等重试 / 同区间冲突 / 区间重叠 / 越界 / 非派生会话拒绝 | `derived > stores only submitted intervals ...` |
| 删除原版后原版 404，已创建派生在删除 + 回收后乃至回收进行中仍可发布读取 | `derived > base deletion and online reclaim` |
| 强杀重启后同一 uploadId 续传、已确认区间保留、再发布读回 | `derived > SIGKILL recovery with the same session` |
| 完整覆盖的旧块在删除 + 回收后物理消失（字节扫描） | `derived > fully overwritten chunks are reclaimed` |
| 8MiB 原版派生 8 版 × 不同分块内 4KiB：发布后与删原版+回收后总长均 ≤9MiB | `derived > acceptance: 8 MiB original ... <= 9 MiB` |

故障夹具（下载挂起门控、GC 延迟、SIGKILL）详见 `tests/fixtures/README.md`。
