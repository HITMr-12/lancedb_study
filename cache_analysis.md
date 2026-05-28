# LanceDB 代码缓存机制分析文档

## 1. 概述

LanceDB 的缓存机制分布在 Rust 核心层、Python 绑定层、Node.js/TypeScript 绑定层中。Rust 核心层包含最复杂的缓存实现，包括一个自定义的**后台刷新缓存（BackgroundCache）**、基于第三方库 **Moka** 的 TTL+容量限制缓存，以及若干简单的惰性初始化缓存。Python 和 Node.js 层则主要包含轻量级的辅助缓存或透传配置。

本分析基于对以下目录代码的审查：
- `rust/lancedb/src/` — Rust 核心实现
- `python/python/lancedb/` — Python SDK
- `nodejs/lancedb/` — TypeScript SDK

---

## 2. Rust 核心层缓存

### 2.1 BackgroundCache — 自定义后台刷新缓存

**位置**：`rust/lancedb/src/utils/background_cache.rs`

**使用场景**：
- `DatasetConsistencyWrapper`（`rust/lancedb/src/table/dataset.rs`）— 缓存 Lance Dataset 实例
- `RemoteTable`（`rust/lancedb/src/remote/table.rs`）— 缓存远程表的 Schema

**存储方式**：
- 内存中的**单值缓存**，每个 `BackgroundCache` 实例只缓存一个值 `V`
- 内部使用 `Arc<Mutex<CacheInner<V, E>>>` 实现线程安全共享
- 值和错误都被包装在 `Arc` 中，支持多线程并发访问

**状态机设计**：
缓存有三种状态：
1. **Empty**：无缓存值，首次 `get()` 会阻塞等待获取
2. **Current(value, cached_at)**：持有有效值及缓存时间戳
3. **Refreshing { previous, future }**：后台刷新中，保留旧值同时发起新请求

**失效策略**：
- **TTL（Time-To-Live）过期**：配置 `ttl`（如 30 秒），超过 TTL 后值过期
- **刷新窗口（Refresh Window）**：配置 `refresh_window`（必须小于 TTL，如 5 秒）
- 当 `elapsed < ttl - refresh_window` 时：值完全新鲜，直接返回
- 当 `ttl - refresh_window <= elapsed < ttl` 时：进入刷新窗口，**启动后台异步获取**，但仍立即返回当前值
- 当 `elapsed >= ttl` 时：值已过期，阻塞等待新获取完成

**淘汰策略**：
- **无容量限制淘汰**：每个实例只存一个值，不存在容量淘汰问题
- **错误恢复**：如果后台刷新失败，保留旧值（如果仍在 TTL 内）；如果旧值也过期，则返回错误

**并发与一致性**：
- 使用 `futures::future::Shared` 实现**单发多等**：多个并发 `get()` 调用共享同一个正在进行的请求
- 使用 `generation` 计数器防止**并发失效竞争**：如果在后台请求进行中调用了 `invalidate()`，新写入会被忽略
- 支持显式 `invalidate()` 和 `seed()` 手动操作

**测试覆盖**：包含完整的单元测试，覆盖 TTL 过期、并发获取、后台刷新、失效竞争、错误恢复、锁中毒恢复等场景。

---

### 2.2 DatasetConsistencyWrapper — Dataset 版本一致性缓存

**位置**：`rust/lancedb/src/table/dataset.rs`

**存储内容**：`Arc<Dataset>`（Lance 底层 Dataset 对象）

**一致性模式**：
| 模式 | 配置 | 行为 |
|------|------|------|
| Lazy | `None` | 永不刷新，始终返回初始 Dataset |
| Strong | `Some(Duration::ZERO)` | 每次 `get()` 都同步检查最新版本 |
| Eventual | `Some(d)` where `d > 0` | 使用 `BackgroundCache` 实现 TTL 刷新 |

**Eventual 模式参数**：
- TTL = `read_consistency_interval`（用户配置）
- `refresh_window = min(3s, TTL / 4)`
- 首次通过 `seed()` 预填充缓存

**失效策略**：
- **写操作触发失效**：`update()` 更新内部状态后调用 `bg_cache.invalidate()`
- **版本切换触发失效**：`as_latest()`、`as_time_travel()`、`reload()` 都会调用 `invalidate()`
- **TTL 过期自动刷新**：由 BackgroundCache 自动管理

---

### 2.3 RemoteDatabase Table Cache — Moka 缓存

**位置**：`rust/lancedb/src/remote/db.rs`

**存储方式**：
```rust
use moka::future::Cache;

table_cache: Cache<String, Arc<RemoteTable<S>>>
```

**Moka 配置**：
- **TTL（Time-To-Live）**：`time_to_live(Duration::from_secs(300))` — 5 分钟
- **最大容量**：`max_capacity(10_000)` — 最多 10,000 个表

**失效策略**：
- **TTL 自动过期**：5 分钟后条目自动失效
- **操作触发移除**：
  - `drop_table()`：`self.table_cache.remove(&cache_key).await`
  - `rename_table()`：先 `remove` 旧 key，再 `insert` 新 key
- **列表/创建/打开时插入**：`table_names()`、`list_tables()`、`create_table()`、`open_table()`、`clone_table()` 都会将表对象插入缓存

**淘汰策略**：
- **Moka 默认 W-TinyLFU**：基于频率和近期访问的近似 LRU 淘汰策略
- 当缓存条目数超过 `max_capacity(10_000)` 时，自动淘汰访问频率最低的条目

**Cache Key 设计**：
- 使用 `build_cache_key(name, namespace)` 函数生成
- 格式：`[u32_len][namespace_bytes]...[u32_len][table_name_bytes]` 的 hex 编码
- 防止命名空间分隔符注入导致的 key 冲突（已通过单元测试验证）

---

### 2.4 RemoteTable Schema Cache — 基于 BackgroundCache 的 Schema 缓存

**位置**：`rust/lancedb/src/remote/table.rs`

**存储内容**：`SchemaRef`（Arrow Schema 的 Arc 引用）

**缓存参数**：
```rust
const SCHEMA_CACHE_TTL: Duration = Duration::from_secs(30);
const SCHEMA_CACHE_REFRESH_WINDOW: Duration = Duration::from_secs(5);
```

**失效策略**：
1. **TTL 过期**：30 秒后自动进入刷新窗口或过期
2. **错误触发失效**：当 HTTP 请求返回特定状态码时（如 404 Not Found），自动调用 `invalidate_schema_cache()`
3. **写操作触发失效**：
   - `add()` / `merge_insert()` 在 `overwrite=true` 时
   - `checkout_version()` / `checkout_latest()` 版本切换时
   - `optimize()` / `create_index()` / `drop_index()` 等元数据变更操作后
4. **显式失效**：`invalidate_schema_cache()` 公共方法

**错误状态码判断**：
```rust
fn should_invalidate_cache_for_status(status: StatusCode) -> bool {
    matches!(status, 
        StatusCode::NOT_FOUND | 
        StatusCode::BAD_REQUEST | 
        StatusCode::UNPROCESSABLE_ENTITY | 
        StatusCode::CONFLICT
    )
}
```
- 注意：401/403（认证错误）和 502/503（临时故障）**不会**触发缓存失效

---

### 2.5 RemoteTable URI Cache — 简单 RwLock 缓存

**位置**：`rust/lancedb/src/remote/table.rs`

**存储方式**：`RwLock<Option<String>>`

**行为**：
- 首次调用 `uri()` 时向远程服务器请求，结果写入 `RwLock`
- 后续调用直接返回缓存值
- **无 TTL、无失效机制**：URI 在表生命周期内假定不变
- 单元测试验证：第二次调用不会触发新的 HTTP 请求

---

### 2.6 PermutationReader Offset Map Cache — 惰性初始化缓存

**位置**：`rust/lancedb/src/dataloader/permutation/reader.rs`

**存储方式**：
```rust
offset_map: Arc<tokio::sync::Mutex<Option<Arc<HashMap<u64, u64>>>>>
```

**行为**：
- 用于 DataLoader 的 permutation reader，缓存 `offset -> row_id` 的映射
- **惰性加载**：首次 `get_offset_map()` 时计算并缓存，后续复用
- **无 TTL、无失效机制**：映射在 split 生命周期内固定不变
- 使用 `tokio::sync::Mutex` 实现异步安全

---

## 3. Python 层缓存

### 3.1 `weak_lru` — 弱引用 LRU 装饰器

**位置**：`python/python/lancedb/embeddings/utils.py`

**用途**：装饰 embedding 函数的方法，缓存模型或 tokenizer 等重对象

**实现机制**：
```python
def weak_lru(maxsize=128):
    def wrapper(func):
        @functools.lru_cache(maxsize)
        def _func(_self, *args, **kwargs):
            return func(_self(), *args, **kwargs)

        @functools.wraps(func)
        def inner(self, *args, **kwargs):
            return _func(weakref.ref(self), *args, **kwargs)
        return inner
    return wrapper
```

**存储方式**：
- 基于 `functools.lru_cache(maxsize)`
- 通过 `weakref.ref(self)` 将实例引用转为弱引用作为缓存 key

**失效策略**：
- **弱引用失效**：当实例被垃圾回收时，对应的缓存条目自动失效
- **LRU 淘汰**：当缓存条目数超过 `maxsize`（默认 128）时，淘汰最久未使用的条目

---

### 3.2 DBConnection Namespace Client Cache

**位置**：`python/python/lancedb/db.py`

**存储方式**：
```python
self._cached_namespace_client: Optional[LanceNamespace] = None
```

**行为**：
- 在 `namespace_client` 属性中延迟初始化
- **无 TTL、无失效机制**：缓存于 `DBConnection` 对象生命周期内
- 文档说明："The result is cached for the lifetime of this connection."

---

### 3.3 `cached_property` 使用

**位置**：`python/python/lancedb/table.py`

**用途**：
```python
@cached_property
def _dataset_uri(self) -> str:
    return _table_uri(self._conn.uri, self.name)

@cached_property
def embedding_functions(self) -> Dict[str, EmbeddingFunctionConfig]:
    ...
```

**行为**：
- Python 标准库 `functools.cached_property`
- 首次访问时计算，之后直接返回缓存值
- 随实例生命周期存在，无显式失效机制

---

### 3.4 Index Cache Size 配置（透传至 Lance）

**位置**：`python/python/lancedb/db.py`、`python/python/lancedb/table.py`

**行为**：
- `index_cache_size` 参数在 `open_table()`、`create_table()` 等 API 中提供
- **已标记为 deprecated**：提示用户改用 session-level cache 配置
- 值透传至 Lance 底层的 `ReadParams.index_cache_size`
- 在 LanceDB Cloud 中被忽略（日志提示 "there is no local cache to configure"）

**Lance 层行为**（不在 LanceDB 代码中，但值得注意）：
- IVF 索引：每个 partition 一个缓存 entry
- BTREE 索引：每个索引一个缓存 entry
- 默认大小：256 entries

---

## 4. Node.js / TypeScript 层缓存

### 4.1 TTLCache

**位置**：`nodejs/lancedb/util.ts`

**实现**：
```typescript
export class TTLCache {
  private readonly cache: Map<string, { value: any; expires: number }>;

  get(key: string): any | undefined {
    const entry = this.cache.get(key);
    if (entry === undefined) return undefined;
    if (entry.expires < Date.now()) {
      this.cache.delete(key);
      return undefined;
    }
    return entry.value;
  }

  set(key: string, value: any): void {
    this.cache.set(key, { value, expires: Date.now() + this.ttl });
  }
}
```

**存储方式**：JavaScript `Map`，内存中键值对存储

**失效策略**：
- **惰性 TTL 过期**：仅在 `get()` 访问时检查 `expires` 时间戳，过期则删除并返回 `undefined`
- **无主动清理**：无定时器或后台任务主动扫描删除过期条目
- **手动删除**：提供 `delete(key)` 方法

**淘汰策略**：
- **无容量限制淘汰**：`Map` 无限增长，无 max_size 限制
- 属于简单实现，不适合大规模缓存场景

---

## 5. 缓存策略汇总对比

| 缓存实现 | 存储位置 | 存储内容 | 容量限制 | TTL | 刷新策略 | 淘汰策略 | 失效方式 |
|----------|----------|----------|----------|-----|----------|----------|----------|
| **BackgroundCache** | Rust 内存 | 单值 (V) | 1 个值 | 可配置 | 后台预刷新 | 无（单值） | 显式 invalidate + TTL |
| **Moka (RemoteDB)** | Rust 内存 | `Arc<RemoteTable>` | 10,000 | 5 分钟 | 无 | W-TinyLFU | TTL + 操作触发 remove |
| **Schema Cache** | Rust 内存 | `SchemaRef` | 1 个值 | 30 秒 | 后台预刷新 (5s 窗口) | 无 | 错误码 + 写操作 + 显式 |
| **URI Cache** | Rust 内存 | `String` | 1 个值 | 无 | 无 | 无 | 无（生命周期内永久） |
| **Offset Map** | Rust 内存 | `HashMap<u64, u64>` | 1 个值 | 无 | 无 | 无 | 无（生命周期内永久） |
| **weak_lru** | Python 内存 | embedding 对象 | 128 | 无 | 无 | LRU | 弱引用 GC |
| **Namespace Client** | Python 内存 | `LanceNamespace` | 1 个值 | 无 | 无 | 无 | 无（连接生命周期） |
| **TTLCache** | Node.js 内存 | 任意值 | 无限制 | 可配置 | 无 | 无 | 惰性 TTL 检查 |

---

## 6. 关键发现

### 6.1 确定的缓存失效策略

**是，存在多种明确的失效策略**：

1. **TTL 自动过期**：BackgroundCache、Moka Cache、TTLCache 都配置了明确的 TTL
2. **写操作触发失效**：
   - `DatasetConsistencyWrapper.update()` → BackgroundCache.invalidate()
   - `RemoteTable` 的 add/merge/optimize/create_index/drop_index/checkout → schema_cache.invalidate()
   - `RemoteDatabase.drop_table()` / `rename_table()` → Moka remove
3. **错误码触发失效**：RemoteTable 在收到 404/400/422/409 时自动失效 schema cache
4. **显式失效 API**：`BackgroundCache.invalidate()`、`RemoteTable.invalidate_schema_cache()`

### 6.2 确定的缓存淘汰策略

**是，存在明确的淘汰策略**：

1. **Moka W-TinyLFU**：RemoteDatabase 的 table cache 使用 Moka 的近似 LRU 淘汰，容量上限 10,000
2. **LRU 淘汰**：Python `weak_lru` 使用 `functools.lru_cache(maxsize=128)`
3. **单值覆盖**：BackgroundCache 及其衍生实现（Schema Cache、Dataset Cache）每个实例只存一个值，新值直接覆盖旧值
4. **无淘汰（风险点）**：
   - Node.js `TTLCache` 使用无界 `Map`，可能无限增长
   - Python `cached_property` 和 `_cached_namespace_client` 随实例生命周期存在，但实例数通常有限
   - Rust URI Cache 和 Offset Map 也是无界单值缓存，但作用域受对象生命周期限制

### 6.3 设计亮点

1. **BackgroundCache 的后台刷新机制**：在刷新窗口内返回旧值并后台更新，避免了高并发场景下的缓存击穿（Cache Stampede）
2. **Generation 计数器**：有效防止了并发 invalidate 与后台请求的竞争条件
3. **Cache Key 安全设计**：RemoteDatabase 使用长度前缀编码防止命名空间分隔符注入
4. **一致性分级**：DatasetConsistencyWrapper 提供 Lazy / Strong / Eventual 三种一致性级别，Eventual 使用 BackgroundCache 实现低延迟最终一致性

### 6.4 潜在风险点

1. **Node.js TTLCache 无容量上限**：如果 key 空间无限增长，可能导致内存泄漏
2. **TTLCache 惰性清理**：过期条目仅在访问时删除，长期不访问的过期条目仍占用内存
3. **Moka Cache 的 5 分钟 TTL**：如果远程表被删除或重命名，缓存中可能残留 5 分钟内的过期引用
4. **Schema Cache 的 30 秒 TTL**：对于频繁变更 schema 的场景，30 秒窗口可能导致短暂的不一致

---

## 7. 结论

LanceDB 的缓存设计体现了**分层、分场景**的设计理念：

- **Rust 核心层**：高性能、并发安全、具备完善的 TTL 和后台刷新机制
- **Python 层**：轻量级辅助缓存，主要用于 embedding 模型和连接对象
- **Node.js 层**：简单 TTL 缓存，功能基本但存在无界增长风险

缓存失效策略**明确且全面**，覆盖了 TTL 过期、写操作触发、错误码触发、显式调用等多种场景。缓存淘汰策略在 Rust 核心层（Moka 的 W-TinyLFU）和 Python `weak_lru` 中**明确实现**，但部分简单缓存（如 Node.js TTLCache）缺乏容量控制，需在特定场景下注意内存使用。

---

## 8. 跨数据库外部修改检测与缓存失效分析

### 8.1 问题场景

当多个数据库实例（或其他使用 Lance 格式的写入者）共享同一份远端 Lance 数据（S3/GCS/Azure Blob）时，一个实例写入新版本后，另一个实例能否检测到外部修改并主动使其本地缓存失效？

### 8.2 结论

**LanceDB 可以检测外部修改并主动使缓存失效，但前提是配置了正确的一致性模式。** 默认的 Lazy 模式完全不会检测。检测机制的核心是重新读取 `_latest.manifest` 文件并对比版本号，而非基于 HTTP Etag 或条件请求。

### 8.3 检测机制详解

#### 8.3.1 核心入口：DatasetConsistencyWrapper 的三种模式

**文件**：`rust/lancedb/src/table/dataset.rs:32-48`

```rust
enum ConsistencyMode {
    Lazy,                                        // 永不检测外部修改
    Strong,                                      // 每次 get() 都检测
    Eventual(BackgroundCache<Arc<Dataset>, Error>), // 基于 TTL 定期检测
}
```

用户通过 `read_consistency_interval` 参数控制：

| 配置值 | 对应模式 | 外部修改检测行为 | 适用场景 |
|---|---|---|---|
| `None`（默认） | **Lazy** | **永不检测**。`get()` 直接返回缓存的 dataset | 单写入者，追求极致读性能 |
| `Some(Duration::ZERO)` | **Strong** | **每次读取都检测**。每次 `get()` 都调用 `checkout_latest()` | 多写入者，需要线性一致性 |
| `Some(d) where d > 0` | **Eventual** | **TTL 过期后检测**。刷新窗口内返回旧值，后台异步更新 | 多写入者，容忍短暂不一致 |

#### 8.3.2 get() 的分发逻辑

**文件**：`rust/lancedb/src/table/dataset.rs:83-107`

```rust
pub async fn get(&self) -> Result<Arc<Dataset>> {
    // 如果处于时间旅行模式（固定版本），直接返回缓存值，不检测外部修改
    {
        let state = self.state.lock()?;
        if state.pinned_version.is_some() {
            return Ok(state.dataset.clone());
        }
    }

    match &self.consistency {
        ConsistencyMode::Eventual(bg_cache) => {
            // 尝试从 BackgroundCache 获取
            // 若在刷新窗口内 → 返回旧值 + 触发后台刷新
            // 若 TTL 已过期 → 阻塞等待同步刷新
            if let Some(dataset) = bg_cache.try_get() {
                return Ok(dataset);
            }
            bg_cache.get(move || refresh_latest(state.clone())).await
        }
        ConsistencyMode::Strong => refresh_latest(self.state.clone()).await,
        ConsistencyMode::Lazy => {
            let state = self.state.lock()?;
            Ok(state.dataset.clone()) // 直接返回，不检测
        }
    }
}
```

#### 8.3.3 外部修改的具体检测方式：refresh_latest()

**文件**：`rust/lancedb/src/table/dataset.rs:247-264`

```rust
async fn refresh_latest(state: Arc<Mutex<DatasetState>>) -> Result<Arc<Dataset>> {
    let dataset = { state.lock()?.dataset.clone() };

    let mut ds = (*dataset).clone();
    ds.checkout_latest().await?;  // 关键：访问对象存储上的 _latest.manifest 文件
    let new_arc = Arc::new(ds);

    {
        let mut state = state.lock()?;
        // 仅当 manifest 版本号 >= 当前缓存版本时才更新
        if state.pinned_version.is_none()
            && new_arc.manifest().version >= state.dataset.manifest().version
        {
            state.dataset = new_arc.clone();
        }
    }

    Ok(new_arc)
}
```

**核心流程**：
1. `ds.checkout_latest()` 向对象存储发起 HTTP GET 请求，读取 `_latest.manifest` 文件
2. Lance 格式在每次事务提交时通过原子重命名（或 S3 条件 PUT）更新 `_latest.manifest` 指针
3. 如果其他数据库已提交新版本，`_latest.manifest` 指向的版本号会增加
4. `refresh_latest()` 对比新版本号与当前缓存版本，若版本增加则更新内部 `Arc<Dataset>`

#### 8.3.4 BackgroundCache 的 TTL 刷新机制

**文件**：`rust/lancedb/src/utils/background_cache.rs`

BackgroundCache 是 Eventual 模式的底层引擎，其状态机行为如下（`background_cache.rs:207-278`）：

```
时间线：  0 ──────────── TTL-refresh_window ──────── TTL ───────────→
         │  新鲜区       │  刷新窗口               │  过期区         │
行为：    直接返回缓存值   后台刷新 + 返回旧值       阻塞等待同步刷新
```

- **新鲜区**（`elapsed < TTL - refresh_window`）：缓存值可信，零 I/O 开销直接返回
- **刷新窗口**（`TTL - refresh_window <= elapsed < TTL`）：启动后台异步 `fetch`（即 `refresh_latest()`），同时立即返回旧值，避免阻塞调用方
- **过期区**（`elapsed >= TTL`）：阻塞等待 `fetch` 完成后再返回

Eventual 模式下的参数设定（`dataset.rs:55-58`）：
```rust
let refresh_window = std::cmp::min(std::time::Duration::from_secs(3), d / 4);
let cache = BackgroundCache::new(d, refresh_window);
```
其中 TTL = 用户配置的 `read_consistency_interval`，刷新窗口 = `min(3s, TTL/4)`。

#### 8.3.5 自身写入后的立即失效

**文件**：`rust/lancedb/src/table/dataset.rs:118-133`

```rust
pub fn update(&self, dataset: Dataset) {
    let mut state = self.state.lock()...;
    // 仅当写入的版本 >= 当前缓存版本时更新
    if dataset.manifest().version >= state.dataset.manifest().version {
        state.dataset = Arc::new(dataset);
    }
    drop(state);
    // Eventual 模式下立即失效 bg_cache，下次 get() 会触发刷新
    if let ConsistencyMode::Eventual(bg_cache) = &self.consistency {
        bg_cache.invalidate();
    }
}
```

自身进程内的写入提交后，`NativeTable` 的各个写入方法（`add()`、`merge()`、`create_index()`、`drop_index()` 等）调用 `self.dataset.update(dataset)` 来：
1. 更新 `Mutex` 中的 `dataset` 为新版本
2. 对于 Eventual 模式，调用 `bg_cache.invalidate()` 将 `BackgroundCache` 状态置为 `Empty`，并递增 `generation` 计数器

#### 8.3.6 Generation 计数器防止并发脏写

**文件**：`rust/lancedb/src/utils/background_cache.rs:293-306`

```rust
fn start_fetch(&self, cache: &mut CacheInner<V, E>, fetch: F, ...) -> SharedFut<V, E> {
    let generation = cache.generation;
    // ... 启动后台任务 ...
    tokio::spawn(async move {
        let result = fut_for_spawn.await;
        let mut cache = inner.lock()...;
        // 仅当 generation 未变化时才写入结果
        if cache.generation != generation {
            return;  // 在后台任务运行期间发生了 invalidate()，丢弃过期结果
        }
        // ... 写入缓存 ...
    });
}
```

**场景**：假设 TTL=60s 的 Eventual 模式下：
1. T=0s：用户调用 `get()`，缓存新鲜，直接返回 v1
2. T=55s：用户调用 `get()`，进入刷新窗口，启动后台任务 fetch v2
3. T=55.1s：用户调用 `update()` 存储 v3，触发 `bg_cache.invalidate()`，`generation` 从 5 变为 6
4. T=56s：后台任务返回 v2，但检测到 `generation`（6）!= 原始值（5），**丢弃 v2**
5. 下次 `get()` 将重新从对象存储拉取最新版本

没有 generation 计数器的保护，v2 会覆盖 v3 导致**版本回退**。

### 8.4 测试验证

**文件**：`rust/lancedb/src/table/dataset.rs:429-558`

代码中包含 4 个直接验证不同一致性模式下外部修改检测行为的测试：

#### 测试 1：Lazy 模式不检测外部修改（第 430 行）

```rust
async fn test_lazy_consistency_never_refreshes() {
    let ds = create_test_dataset(uri).await;
    let wrapper = DatasetConsistencyWrapper::new_latest(ds, None);  // Lazy
    let v1 = wrapper.get().await.unwrap().version().version;       // v1 = 1

    append_to_dataset(uri).await;  // 模拟外部写入 → v2

    let v_after = wrapper.get().await.unwrap().version().version;
    assert_eq!(v1, v_after);  // 仍然是 v1，外部写入不可见
}
```

#### 测试 2：Strong 模式立即检测外部修改（第 447 行）

```rust
async fn test_strong_consistency_always_refreshes() {
    let wrapper = DatasetConsistencyWrapper::new_latest(ds, Some(Duration::ZERO)); // Strong
    let v1 = wrapper.get().await.unwrap().version().version;  // v1 = 1

    append_to_dataset(uri).await;  // 模拟外部写入 → v2

    let v_after = wrapper.get().await.unwrap().version().version;
    assert_eq!(v_after, v1 + 1);  // 成功检测到 v2
}
```

#### 测试 3：Eventual 模式 TTL 过期后检测外部修改（第 464 行）

```rust
async fn test_eventual_consistency_background_refresh() {
    let wrapper = DatasetConsistencyWrapper::new_latest(ds, Some(Duration::from_millis(200)));

    let v1 = wrapper.get().await.unwrap().version().version;
    assert_eq!(v1, 1);

    append_to_dataset(uri).await;  // 外部写入 → v2

    // TTL 内：返回旧值
    let v_cached = wrapper.get().await.unwrap().version().version;
    assert_eq!(v_cached, 1);

    // TTL 过期后：检测到 v2
    tokio::time::sleep(Duration::from_millis(300)).await;
    let v_after = wrapper.get().await.unwrap().version().version;
    assert_eq!(v_after, 2);
}
```

#### 测试 4：update() 立即失效 Eventual 缓存（第 493 行）

```rust
async fn test_eventual_consistency_update_invalidates_cache() {
    let wrapper = DatasetConsistencyWrapper::new_latest(ds_v1, Some(Duration::from_secs(60)));
    let ds_v2 = append_to_dataset(uri).await;
    wrapper.update(ds_v2);  // 模拟自身写入

    let v = wrapper.get().await.unwrap().version().version;
    assert_eq!(v, 2);  // update() 使 bg_cache 失效，get() 立即返回 v2
}
```

#### 测试 5：Strong 模式下的 I/O 开销（第 511 行）

```rust
async fn test_iops_open_strong_consistency() {
    // 验证 Strong 模式下每次 schema() 调用产生 1 次额外读 I/O（读取 _latest.manifest）
    table.schema().await.unwrap();
    let stats = io_stats.incremental_stats();
    assert_eq!(stats.read_iops, 1);
}
```

### 8.5 配置方式

#### Rust API

```rust
use std::time::Duration;

// Strong consistency: 每次读取都检测外部修改
let db = lancedb::connect("s3://my-bucket/data")
    .read_consistency_interval(Duration::ZERO)
    .execute()
    .await?;

// Eventual consistency: 每 30 秒检测一次
let db = lancedb::connect("s3://my-bucket/data")
    .read_consistency_interval(Duration::from_secs(30))
    .execute()
    .await?;

// Lazy consistency (默认): 从不检测外部修改
let db = lancedb::connect("s3://my-bucket/data")
    .execute()
    .await?;
```

#### Python API

```python
import lancedb
from datetime import timedelta

# Strong consistency
db = lancedb.connect("s3://my-bucket/data",
    read_consistency_interval=timedelta(seconds=0))

# Eventual consistency: 每 30 秒检测
db = lancedb.connect("s3://my-bucket/data",
    read_consistency_interval=timedelta(seconds=30))

# Lazy consistency (默认)
db = lancedb.connect("s3://my-bucket/data")
```

### 8.6 一致性语义完整对比

| 维度 | Lazy（默认） | Eventual | Strong |
|------|-------------|----------|--------|
| **检测外部修改** | 不检测 | TTL 过期后检测 | 每次读取都检测 |
| **读 I/O 开销** | 首次后零开销 | 摊还在 TTL 周期内 | 每次 `get()` 1 次额外 I/O |
| **数据新鲜度** | 打开时的快照 | 最多落后 TTL 时间 | 实时一致 |
| **适用写入者** | 单写入者 | 多写入者（容忍延迟） | 多写入者（需要强一致） |
| **内部机制** | `Mutex<Arc<Dataset>>` | `BackgroundCache` + `refresh_latest()` | 直接调用 `refresh_latest()` |
| **自身写入后** | 立即可见（update） | 立即可见（invalidate） | 立即可见（update） |
| **时间旅行时** | 固定版本，不检测 | 固定版本，不检测 | 固定版本，不检测 |

### 8.7 关键的缺失机制

#### 8.7.1 无 Etag/条件请求

整个 LanceDB 代码库中不存在 `etag`、`If-None-Match`、`If-Match` 等 HTTP 条件请求的使用。`_latest.manifest` 的每次读取都是完整拉取（无条件 GET），无法利用 S3/GCS 的条件读取节省带宽。

#### 8.7.2 无分布式写锁定

LanceDB 自身不实现分布式锁或信号量。并发写入的安全性由底层 Lance 格式的原子提交机制保证（S3 上的条件 PUT、本地文件系统上的原子重命名）。如果两个写入者同时提交，先完成原子操作的胜出，另一个失败。

#### 8.7.3 无推送通知机制

不存在类似于 PostgreSQL `NOTIFY`、etcd watch 或 CDC 的变更通知机制。外部修改只能通过**轮询**（Strong 模式的每次读取，或 Eventual 模式的定期 TTL 过期）来检测。

### 8.8 典型场景指南

#### 场景 A：单个写入者 + 多个只读副本

```
写入者 ──write──▶ S3/Lance 数据
                      │
只读副本1 ──read──▶ (Lazy 模式, 默认)
只读副本2 ──read──▶ (Lazy 模式, 默认)
```

**推荐配置**：只读副本使用 **Lazy 模式**（默认），写入者写入后只读副本通过 `table.checkout_latest()` 获取最新版本。

**原因**：单写入者意味着只有写入者会修改数据，只读副本不需要检测外部修改。需要最新数据时显式调用 `checkout_latest()` 即可。

#### 场景 B：多个写入者（需要强一致）

```
写入者A ──write──▶ S3/Lance 数据 ◀──write── 写入者B
                      │
读取者C ──read──▶ (Strong 模式)
```

**推荐配置**：所有参与者使用 **Strong 模式**（`read_consistency_interval=0`）。

**代价**：每次 `get()` 都会产生 1 次对象存储读取 I/O（约 50-100ms 延迟），但保证读到最新提交的数据。

#### 场景 C：多个写入者（容忍最终一致）

```
写入者A ──write──▶ S3/Lance 数据 ◀──write── 写入者B
                      │
读取者C ──read──▶ (Eventual 模式, TTL=30s)
```

**推荐配置**：读取者使用 **Eventual 模式**（`read_consistency_interval=30s`）。

**代价与收益**：最多看到 30 秒前的旧数据，但 30 秒内的所有 `get()` 调用零额外 I/O，仅在后台刷新时产生 I/O。

---

## 9. 缓存实现方案设计（参考企业版架构）

### 9.1 参考来源

[LanceDB Enterprise](https://docs.lancedb.com/enterprise) 中描述的企业版缓存架构核心特征：

- **分布式 NVMe SSD 混合缓存**：在计算节点本地使用 NVMe SSD 缓存热点数据，避免每次查询都往返对象存储
- **一致性哈希分片**：缓存按一致性哈希分布在集群各节点
- **LRU 淘汰策略**：热点数据保留在本地 NVMe，直到按 LRU 老化淘汰
- **镜像缓存（Mirrored Cache）**：每个查询副本维护数据子集的同步副本，提供节点故障容错
- **性能提升**：对象存储读取从 500–1000 ms 降至 50–200 ms（缓存命中时 tens of ms）
- **不支持索引缓存**：Plan Executor 仅缓存表数据，不缓存索引

[GitHub Issue #3106](https://github.com/lancedb/lancedb/issues/3106) 中社区对开源版提出的需求：

- 支持可插拔的对象存储缓存层（Pluggable Caching Layer on Object Store）
- 对象存储（S3/GCS/Azure）每次读取都产生延迟和出流量费用
- 需要一种机制在本地磁盘或内存中缓存对象存储的数据块

### 9.2 设计原则

基于现有开源代码架构（`WrappingObjectStore`、`ObjectStoreParams`、`Session`），本方案遵循以下原则：

1. **复用现有扩展点**：通过 `ObjectStoreParams.object_store_wrapper` 插入缓存层，与 `MirroringObjectStoreWrapper` 机制一致
2. **分层缓存**：L1 内存缓存（高频小块）+ L2 本地磁盘缓存（大对象、冷数据），参考企业版 NVMe 缓存思路
3. **无侵入性**：不修改 Lance 核心或 LanceDB 的表/查询逻辑，仅在存储层拦截 `get`/`put`/`head` 操作
4. **可配置**：通过 `storage_options` 或 `Session` 配置缓存路径、容量、TTL
5. **一致性安全**：写操作（put/delete）直写对象存储并同步失效本地缓存，避免脏读

### 9.3 整体架构

```
┌─────────────────────────────────────────────┐
│              Query / Read Path               │
└──────────────┬──────────────────────────────┘
               │
┌──────────────▼──────────────────────────────┐
│  TieredObjectStoreWrapper (WrappingObjectStore)│
│  ┌───────────────────────────────────────┐  │
│  │  L1: In-Memory Cache (moka::sync::Cache)│ │
│  │  - Small objects (< 64KB)              │  │
│  │  - TTL: 5 min                          │  │
│  │  - Max capacity: 10,000 entries        │  │
│  └───────────────────────────────────────┘  │
│  ┌───────────────────────────────────────┐  │
│  │  L2: Local Disk Cache (rocksdb/fs)    │  │
│  │  - Large objects / cold fallback      │  │
│  │  - LRU eviction, max size configurable │  │
│  │  - Checksum verification on read       │  │
│  └───────────────────────────────────────┘  │
└──────────────┬──────────────────────────────┘
               │ cache miss
┌──────────────▼──────────────────────────────┐
│           Primary Object Store               │
│        (S3 / GCS / Azure / Local)            │
└─────────────────────────────────────────────┘
```

### 9.4 核心实现：TieredObjectStoreWrapper

**文件位置建议**：`rust/lancedb/src/io/object_store/cache.rs`

```rust
use std::sync::Arc;
use object_store::{ObjectStore, GetResult, PutResult, Path, GetOptions, PutOptions, ...};
use lance::io::WrappingObjectStore;
use moka::sync::Cache as MokaCache;

/// Configuration for the tiered cache layer
#[derive(Debug, Clone)]
pub struct CacheConfig {
    /// L1: Max memory cache entries
    pub memory_max_capacity: u64,
    /// L1: Memory cache TTL in seconds
    pub memory_ttl_secs: u64,
    /// L2: Local disk cache directory
    pub disk_cache_dir: Option<std::path::PathBuf>,
    /// L2: Max disk cache size in bytes (default 10GB)
    pub disk_max_bytes: u64,
    /// Objects larger than this go directly to disk (default 64KB)
    pub memory_object_threshold: usize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            memory_max_capacity: 10_000,
            memory_ttl_secs: 300,
            disk_cache_dir: None,
            disk_max_bytes: 10 * 1024 * 1024 * 1024, // 10GB
            memory_object_threshold: 64 * 1024,       // 64KB
        }
    }
}

pub struct TieredObjectStore {
    primary: Arc<dyn ObjectStore>,
    /// L1: In-memory cache for small, hot objects (manifests, metadata)
    memory_cache: MokaCache<Path, Arc<[u8]>>,
    /// L2: Optional disk cache for larger objects (data pages, indices)
    disk_cache: Option<DiskCache>,
    config: CacheConfig,
}

#[async_trait]
impl ObjectStore for TieredObjectStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        // 1. Try L1 memory cache for small metadata objects
        if options.head.is_none() && self.is_cacheable(location) {
            if let Some(data) = self.memory_cache.get(location) {
                return Ok(GetResult::Stream {
                    payload: object_store::PutPayload::from_bytes(data.to_vec().into()),
                    meta: ObjectMeta { location: location.clone(), last_modified: ..., size: data.len(), ... },
                    range: None,
                });
            }
        }

        // 2. Try L2 disk cache
        if let Some(disk) = &self.disk_cache {
            if let Some(cached_path) = disk.get(location).await? {
                return self.primary.get_opts(&cached_path, options).await;
            }
        }

        // 3. Cache miss: fetch from primary
        let result = self.primary.get_opts(location, options).await?;

        // 4. Populate caches asynchronously (fire-and-forget)
        if self.is_cacheable(location) {
            self.populate_cache(location.clone(), result).await?;
        }

        Ok(result)
    }

    async fn put_opts(&self, location: &Path, bytes: PutPayload, options: PutOptions) -> Result<PutResult> {
        // Write-through: write to primary first
        let result = self.primary.put_opts(location, bytes, options).await?;
        // Invalidate local caches to prevent stale reads
        self.invalidate(location).await;
        Ok(result)
    }

    async fn delete(&self, location: &Path) -> Result<()> {
        self.primary.delete(location).await?;
        self.invalidate(location).await;
        Ok(())
    }

    // Reads for listing operations bypass cache
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.primary.list(prefix)
    }
}

impl TieredObjectStore {
    fn is_cacheable(&self, path: &Path) -> bool {
        // Cache data files and metadata, but not transient files
        let filename = path.filename().unwrap_or("");
        !filename.ends_with("_latest.manifest") // Manifest is mutable, handled separately
            && (filename.ends_with(".lance")
                || filename.ends_with(".arrow")
                || filename.contains("_versions"))
    }

    async fn invalidate(&self, location: &Path) {
        self.memory_cache.invalidate(location).await;
        if let Some(disk) = &self.disk_cache {
            disk.delete(location).await;
        }
    }

    async fn populate_cache(&self, location: Path, result: GetResult) -> Result<()> {
        // Read the full payload
        let bytes = result.bytes().await?;

        if bytes.len() <= self.config.memory_object_threshold {
            // L1: Store small objects in memory
            self.memory_cache.insert(location, Arc::from(bytes.to_vec())).await;
        } else if let Some(disk) = &self.disk_cache {
            // L2: Store large objects on local disk
            disk.put(location, bytes).await?;
        }
        Ok(())
    }
}

pub struct TieredObjectStoreWrapper {
    config: CacheConfig,
}

impl TieredObjectStoreWrapper {
    pub fn new(config: CacheConfig) -> Self {
        Self { config }
    }
}

impl WrappingObjectStore for TieredObjectStoreWrapper {
    fn wrap(&self, _store_prefix: &str, primary: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        let memory_cache = MokaCache::builder()
            .max_capacity(self.config.memory_max_capacity)
            .time_to_live(std::time::Duration::from_secs(self.config.memory_ttl_secs))
            .build();

        let disk_cache = self.config.disk_cache_dir.as_ref().map(|dir| {
            DiskCache::new(dir.clone(), self.config.disk_max_bytes)
        });

        Arc::new(TieredObjectStore {
            primary,
            memory_cache,
            disk_cache,
            config: self.config.clone(),
        })
    }
}
```

### 9.5 L2 磁盘缓存实现思路

**存储格式**：文件系统 + 索引（参考企业版 NVMe 缓存思路）

```rust
pub struct DiskCache {
    root: std::path::PathBuf,
    index: sled::Db, // 或 rocksdb，用于 path -> (file_hash, size, accessed_at) 映射
    max_bytes: u64,
    current_bytes: Arc<std::sync::atomic::AtomicU64>,
}

impl DiskCache {
    pub fn new(root: std::path::PathBuf, max_bytes: u64) -> Self {
        std::fs::create_dir_all(&root).ok();
        let index = sled::open(root.join("index.sled")).expect("disk cache index");
        Self { root, index, max_bytes, current_bytes: Arc::new(AtomicU64::new(0)) }
    }

    pub async fn get(&self, path: &Path) -> Result<Option<Path>> {
        let key = path.as_ref().as_bytes();
        if let Some(meta_bytes) = self.index.get(key)? {
            let meta: CacheMeta = bincode::deserialize(&meta_bytes)?;
            let file_path = self.root.join(&meta.file_hash);
            if file_path.exists() {
                // Update LRU timestamp
                self.index.insert(key, bincode::serialize(&meta.touch())?)?;
                return Ok(Some(object_store::Path::from_filesystem_path(file_path)?));
            }
        }
        Ok(None)
    }

    pub async fn put(&self, path: Path, bytes: Bytes) -> Result<()> {
        let required = bytes.len() as u64;
        self.make_room(required).await?;

        let hash = blake3::hash(&bytes).to_hex().to_string();
        let file_path = self.root.join(&hash);
        tokio::fs::write(&file_path, bytes).await?;

        let meta = CacheMeta {
            file_hash: hash,
            size: required,
            accessed_at: std::time::SystemTime::now(),
        };
        self.index.insert(path.as_ref().as_bytes(), bincode::serialize(&meta)?)?;
        self.current_bytes.fetch_add(required, Ordering::SeqCst);
        Ok(())
    }

    async fn make_room(&self, required: u64) -> Result<()> {
        while self.current_bytes.load(Ordering::SeqCst) + required > self.max_bytes {
            // LRU eviction: find oldest accessed_at entry
            let to_evict = self.find_oldest_entry()?;
            if let Some((key, meta)) = to_evict {
                let file_path = self.root.join(&meta.file_hash);
                tokio::fs::remove_file(file_path).await.ok();
                self.index.remove(&key)?;
                self.current_bytes.fetch_sub(meta.size, Ordering::SeqCst);
            } else {
                break;
            }
        }
        Ok(())
    }
}
```

### 9.6 与现有代码的集成点

**1. 通过 `storage_options` 配置缓存**

在 `ListingDatabaseOptions::parse_from_map()` 中解析新的 storage option：

```rust
pub const OPT_CACHE_ENABLE: &str = "cache_enabled";
pub const OPT_CACHE_DIR: &str = "cache_dir";
pub const OPT_CACHE_MAX_SIZE: &str = "cache_max_size_gb";
pub const OPT_CACHE_MEMORY_ENTRIES: &str = "cache_memory_entries";
```

用户连接时启用：
```python
db = lancedb.connect("s3://bucket/db", storage_options={
    "cache_enabled": "true",
    "cache_dir": "/tmp/lancedb_cache",
    "cache_max_size_gb": "50",
})
```

**2. 在 `ListingDatabase` 中注入 wrapper**

参考 `MirroringObjectStoreWrapper` 的集成方式（`rust/lancedb/src/io/object_store.rs`）：

```rust
// In database/listing.rs or connection.rs
let store_params = ObjectStoreParams {
    object_store_wrapper: if cache_enabled {
        Some(Arc::new(TieredObjectStoreWrapper::new(cache_config)))
    } else {
        None
    },
    ..Default::default()
};
```

**3. Session 级别缓存共享**

参考 `database/listing.rs:257` 中 `session: Arc<lance::session::Session>` 的使用：

- 当前 `Session` 主要用于 `store_registry()`
- 可以在 `Session` 中增加 `cache_factory` 字段，使同一 Session 内的多个表共享同一个缓存后端
- 避免同一数据集被多个表打开时产生重复缓存

**4. 与 `MirroringObjectStoreWrapper` 的兼容性**

支持 wrapper 链式组合：
```rust
// Mirroring (primary -> secondary) -> Cache (cache -> primary)
// 或 Cache -> Mirroring
let cache_wrapper = Arc::new(TieredObjectStoreWrapper::new(config));
let mirror_wrapper = Arc::new(MirroringObjectStoreWrapper::new(secondary_store));

// 通过组合模式支持多个 wrapper
```

### 9.7 Node.js 层 TTLCache 改进

针对分析中发现的 **TTLCache 无界增长** 风险，参考企业版 LRU 淘汰策略进行改进：

```typescript
// nodejs/lancedb/util.ts
export class LRUCache<K, V> {
  private readonly cache: Map<K, { value: V; expires: number }>;
  private readonly maxSize: number;

  constructor(private readonly ttl: number, maxSize: number = 1000) {
    this.cache = new Map();
    this.maxSize = maxSize;
  }

  get(key: K): V | undefined {
    const entry = this.cache.get(key);
    if (entry === undefined) return undefined;
    if (entry.expires < Date.now()) {
      this.cache.delete(key);
      return undefined;
    }
    // LRU: delete and re-insert to move to end
    this.cache.delete(key);
    this.cache.set(key, entry);
    return entry.value;
  }

  set(key: K, value: V): void {
    if (this.cache.has(key)) {
      this.cache.delete(key);
    } else if (this.cache.size >= this.maxSize) {
      // Evict oldest (first) entry
      const firstKey = this.cache.keys().next().value;
      this.cache.delete(firstKey);
    }
    this.cache.set(key, { value, expires: Date.now() + this.ttl });
  }

  delete(key: K): void {
    this.cache.delete(key);
  }
}
```

### 9.8 方案对比：开源实现 vs 企业版

| 维度 | 本方案（开源版可落地） | LanceDB Enterprise |
|------|----------------------|-------------------|
| **存储介质** | L1 内存 + L2 本地 SSD | 分布式 NVMe SSD |
| **部署形态** | 单节点本地缓存 | 多节点分布式缓存 |
| **分片策略** | 无（单节点本地） | 一致性哈希分片 |
| **容错机制** | 无（缓存 miss 回源即可） | 镜像缓存 2+ 副本 |
| **淘汰策略** | L1: Moka TTL; L2: LRU | LRU |
| **配置方式** | `storage_options` 键值对 | 平台托管自动配置 |
| **索引缓存** | 可缓存（通过 wrapper） | 不缓存索引 |
| **写策略** | Write-through + 失效 | Write-through / Write-back |
| **性能目标** | 从 500ms 降至 50-100ms | 从 500ms 降至 50-200ms，10K QPS |

### 9.9 实施路线图建议

**Phase 1: 最小可行缓存（MVP）**
- 实现 `TieredObjectStoreWrapper` 的 L1 内存缓存（基于 `moka::sync::Cache`）
- 支持通过 `storage_options` 启用和配置
- 仅缓存不可变的 `.lance` 数据文件和 `.arrow` 元数据文件
- 目标：解决重复读取小对象（manifest、schema）的延迟问题

**Phase 2: 本地磁盘缓存（L2）**
- 引入 `sled` 或 `rocksdb` 作为磁盘缓存索引
- 实现 LRU 淘汰和容量管理
- 支持大对象（如向量索引页、数据页）的本地缓存
- 目标：解决大数据集首次查询后重复读取的延迟问题

**Phase 3: Session 级缓存共享与预热**
- 在 `Session` 中共享缓存实例，使同一会话内的多个表共享缓存空间
- 实现 `Table.prewarm_cache(columns)` API，主动将热点数据加载到缓存
- 目标：支持 RAG、推荐系统等重复查询场景的亚毫秒级响应

**Phase 4: 企业版能力对齐（可选）**
- 分布式缓存协调（基于 etcd 或 gossip 协议）
- 缓存预热与副本同步
- Write-back 模式与持久化保证
- 目标：为 BYOC / 私有化部署提供企业级缓存能力

### 9.10 风险评估与缓解

| 风险 | 影响 | 缓解措施 |
|------|------|----------|
| 缓存与对象存储不一致 | 脏读旧数据 | Write-through + 写操作立即失效缓存；manifest 文件不缓存 |
| 本地磁盘满 | 服务不可用 | LRU 淘汰 + 最大容量硬限制；cache miss 时回源读取 |
| 多进程并发写缓存 | 索引损坏 | 使用 `sled`/`rocksdb` 的 MVCC；缓存文件使用内容寻址（hash 命名） |
| 缓存预热导致冷启动慢 | 首次查询延迟高 | 支持显式 `prewarm()` API；后台异步填充 |
| 敏感数据残留磁盘 | 安全风险 | 缓存目录支持加密；提供 `clear_cache()` API |

---

## 10. 总结

本分析文档涵盖了两大核心主题：

### 10.1 缓存架构与机制

LanceDB 的缓存设计体现了**分层、分场景**的设计理念：

- **Rust 核心层**：高性能、并发安全、具备完善的 TTL 和后台刷新机制
- **Python 层**：轻量级辅助缓存，主要用于 embedding 模型和连接对象
- **Node.js 层**：简单 TTL 缓存，功能基本但存在无界增长风险

缓存失效策略**明确且全面**，覆盖了 TTL 过期、写操作触发、错误码触发、显式调用等多种场景。缓存淘汰策略在 Rust 核心层（Moka 的 W-TinyLFU）和 Python `weak_lru` 中**明确实现**。

### 10.2 跨数据库外部修改检测

当多个数据库实例共享同一份远端 Lance 数据时，**LanceDB 可以通过配置 `read_consistency_interval` 来检测外部修改并主动使缓存失效**：

- **Strong 模式**（`interval=0`）每次读取都访问 `_latest.manifest` 检测版本变更，提供近线性一致性保证
- **Eventual 模式**（`interval>0`）通过 `BackgroundCache` 的 TTL + 后台刷新机制摊还检测开销
- **默认 Lazy 模式**（`interval=None`）完全不检测外部修改，适用于单写入者场景

检测机制基于重新读取 `_latest.manifest` 的版本号对比，由 `DatasetConsistencyWrapper` 和 `BackgroundCache` 的 generation 计数器联合保证并发安全。详见第 8 节。

### 10.3 缓存实现方案

以 **LanceDB Enterprise 的分布式 NVMe 缓存架构** 为参考，结合开源版已有的 `WrappingObjectStore` 扩展点，提出了一套**可落地的分层缓存实现**：

1. **L1 内存缓存**：使用 `moka::sync::Cache` 缓存小对象（metadata、manifest），利用企业版相同的 **TTL + 容量限制** 策略
2. **L2 本地磁盘缓存**：使用内容寻址 + `sled`/`rocksdb` 索引实现 **LRU 淘汰**，模拟企业版 NVMe 缓存层
3. **零侵入集成**：通过 `ObjectStoreParams.object_store_wrapper` 注入，与现有 `MirroringObjectStoreWrapper` 完全兼容
4. **渐进式交付**：从 Phase 1 的内存缓存到 Phase 4 的分布式缓存，逐步对齐企业版能力

该方案在不改动 LanceDB 核心查询引擎的前提下，显著降低对象存储的重复读取延迟，同时为未来向企业版分布式缓存演进保留了架构一致性。
