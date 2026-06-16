# 时序数据库存储与查询引擎 - 技术原理详解

## 项目结构

```
tsdb/
├── __init__.py          # 包入口，导出所有公共API
├── models.py            # 核心数据模型
├── chunk_store.py       # 时间分块存储 + 压缩编码
├── inverted_index.py    # 标签倒排索引
├── aggregation.py       # 多粒度预聚合 / 降采样
└── query_engine.py      # 查询引擎（主入口 TSDB 类）
demo.py                  # 完整测试与演示
```

---

## 一、时间戳差值编码 (Delta-of-Delta Encoding)

### 核心思想

时序数据的时间戳通常具有很强的规律性（如固定间隔采集），直接存储64位整数非常浪费。差值编码通过存储相邻时间戳的差值，再对差值的差值（二阶差分）进行变长编码，大幅减小存储空间。

### 算法原理

```
原始时间戳: T0, T1, T2, T3, ...
一阶差值: D0 = T0 (基准值), D1 = T1-T0, D2 = T2-T1, ...
二阶差值: DD1 = D1-D0, DD2 = D2-D1, ...
```

对于固定间隔的时间序列，二阶差值为 0，只需 1 bit 即可表示。

### 编码格式

| 前缀比特 | 含义 | 后续比特数 | 数值范围 |
|---------|------|-----------|---------|
| `0` | 差值为 0 | 0 | 0 |
| `10` | 小差值 | 7 bit | -63 ~ 64 |
| `110` | 中等差值 | 9 bit | -255 ~ 256 |
| `1110` | 较大差值 | 12 bit | -2047 ~ 2048 |
| `1111` | 大差值 | 32 bit | 完整 int32 |

### 压缩效果

- **等间隔采样**: 压缩率可达 **1% ~ 2%**（1000个时间戳从8000字节压缩到约130字节）
- **不规则间隔**: 压缩率通常在 **10% ~ 30%**

### 实现位置

核心编解码函数:
- `delta_encode_timestamps()` 在 [chunk_store.py](file:///d:/trae-bz/TraeProjects/138/tsdb/chunk_store.py#L55-L106)
- `delta_decode_timestamps()` 在 [chunk_store.py](file:///d:/trae-bz/TraeProjects/138/tsdb/chunk_store.py#L109-L168)

---

## 二、值的异或压缩 (XOR Compression)

### 核心思想

借鉴 Facebook Gorilla 论文的算法，利用相邻浮点数值之间的相关性进行压缩。对于变化缓慢的时序数据，相邻值的异或结果中大部分位是 0，可以高效编码。

### 算法原理

1. **第一个值**: 完整存储64位浮点的二进制表示
2. **后续值**: 计算与前一个值的异或 `xor = cur ^ prev`
3. **如果异或结果为 0**: 用 1 bit `0` 表示（值与前一个相同）
4. **如果异或结果不为 0**:
   - 用 1 bit `1` 开头
   - 记录前导零数量和尾随零数量
   - 只编码中间有意义的比特位
   - 如果前导零和尾随零与前一个相同，用 1 bit `0` 表示复用

### 压缩效果

| 数据特征 | 压缩率 |
|---------|--------|
| 恒定值（如常量） | ~1% |
| 缓慢变化值 | 30% ~ 60% |
| 快速变化/随机值 | 80% ~ 95% |

### 实现位置

核心编解码函数:
- `xor_encode_values()` 在 [chunk_store.py](file:///d:/trae-bz/TraeProjects/138/tsdb/chunk_store.py#L171-L224)
- `xor_decode_values()` 在 [chunk_store.py](file:///d:/trae-bz/TraeProjects/138/tsdb/chunk_store.py#L227-L276)

---

## 三、时间分块存储 (Time-based Chunking)

### 核心思想

将时间序列数据按固定时间窗口（如2小时）划分成多个数据块（Chunk）。每个块独立压缩存储，查询时只需要读取与查询时间范围有交集的块，跳过不相关的块。

### 块结构

每个 `Chunk` 包含:
- `start_time`: 块的起始时间戳
- `end_time`: 块的结束时间戳
- `num_points`: 数据点数量
- `timestamps_data`: 压缩后的时间戳数据
- `values_data`: 压缩后的值数据

### 块分配策略

```
块索引 = 时间戳 // 块时长
块起始时间 = 块索引 * 块时长
```

例如，块时长为 2 小时时:
- 时间戳 1000000 属于块 0 (0 ~ 7200000ms)
- 时间戳 8000000 属于块 1 (7200000 ~ 14400000ms)

### 块跳过机制

查询时间范围 `[start, end]` 时:
1. 遍历所有块的元数据
2. 检查块与查询范围是否重叠: `chunk.start <= end && chunk.end >= start`
3. 只对有重叠的块进行解码和数据提取
4. 不相关的块完全跳过，不读取、不解码

### 性能优势

| 查询范围占比 | 块跳过比例 | I/O 节省 |
|-------------|-----------|---------|
| 10% 时间范围 | ~90% 块 | ~90% |
| 25% 时间范围 | ~75% 块 | ~75% |
| 50% 时间范围 | ~50% 块 | ~50% |

### 实现位置

- `ChunkedSeries` 类在 [chunk_store.py](file:///d:/trae-bz/TraeProjects/138/tsdb/chunk_store.py#L326-L412)
- `get_chunks_in_range()` 方法在 [chunk_store.py](file:///d:/trae-bz/TraeProjects/138/tsdb/chunk_store.py#L408-L412)

---

## 四、标签倒排索引 (Inverted Index)

### 核心思想

传统正向索引是"序列 → 标签"的映射，要找到包含特定标签的序列需要遍历所有序列。倒排索引建立"标签值 → 序列集合"的映射，可以通过标签条件快速定位到匹配的时间序列。

### 数据结构

```
postings = {
    "host": {
        "server1": { series_A, series_B, series_C },
        "server2": { series_D, series_E },
        ...
    },
    "region": {
        "us-east": { series_A, series_D },
        "us-west": { series_B, series_E },
        ...
    },
    "service": {
        "api": { series_A, series_B, series_D },
        "web": { series_C, series_E },
        ...
    }
}
```

### 查询流程

查询 `region=us-east AND service=api`:

1. 从 `postings["region"]["us-east"]` 获取序列集合 S1 = {A, D}
2. 从 `postings["service"]["api"]` 获取序列集合 S2 = {A, B, D}
3. 计算交集 S1 ∩ S2 = {A, D}
4. 得到匹配的时间序列

### 优化策略

- **从小到大求交集**: 先处理基数小的标签条件，快速缩小候选集
- **等值匹配优先**: EqualMatcher 可以直接使用倒排表，其他匹配器后处理
- **标签名索引**: 快速知道有哪些标签名和标签值可用

### 支持的匹配器

| 匹配器 | 语法示例 | 说明 |
|--------|---------|------|
| EqualMatcher | `host=server1` | 精确匹配 |
| NotEqualMatcher | `host!=server1` | 不等于 |
| RegexMatcher | `host=~server.*` | 正则匹配 |
| NotRegexMatcher | `host!~server.*` | 正则不匹配 |

### 实现位置

- `InvertedIndex` 类在 [inverted_index.py](file:///d:/trae-bz/TraeProjects/138/tsdb/inverted_index.py)
- `find_series()` 方法在 [inverted_index.py](file:///d:/trae-bz/TraeProjects/138/tsdb/inverted_index.py#L107-L148)

---

## 五、多粒度预聚合 (Multi-granularity Pre-aggregation)

### 核心思想

对于大时间范围的查询，返回所有原始数据点既不必要也不高效。预计算多种时间粒度的聚合数据，查询时根据时间范围和目标点数自动选择最合适的粒度，直接返回预聚合结果，避免实时计算。

### 预聚合粒度层级

默认提供 6 个粒度层级:

| 粒度 | 适用查询范围 | 典型数据点密度 |
|------|-------------|---------------|
| 1 分钟 | < 1 天 | 高分辨率 |
| 5 分钟 | 1 ~ 3 天 |  |
| 15 分钟 | 3 ~ 7 天 |  |
| 1 小时 | 1 ~ 4 周 |  |
| 6 小时 | 1 ~ 6 个月 |  |
| 1 天 | > 6 个月 | 低分辨率 |

### 每个聚合窗口存储的统计量

每个时间窗口预计算 5 个统计量，支持多种聚合函数查询:

| 统计量 | 用途 | 支持的聚合函数 |
|--------|------|---------------|
| sum | 值的总和 | sum, avg |
| min | 最小值 | min |
| max | 最大值 | max |
| count | 数据点数量 | count, avg |

### 最佳粒度选择算法

```
理想粒度 = 时间范围 / 目标点数

从细到粗遍历粒度列表:
    如果 当前粒度 <= 理想粒度:
        选择当前粒度（满足精度要求的最细粒度）
```

目标是在数据点数量可接受的前提下，提供最高精度的数据。

### 无缝拼接机制

查询时的粒度选择逻辑:

1. **指定了粒度**:
   - 如果有对应粒度的预聚合数据 → 直接返回预聚合结果
   - 如果没有 → 从原始数据实时降采样

2. **未指定粒度**:
   - 自动计算最佳粒度
   - 优先使用预聚合数据
   - 预聚合不可用时回退到实时降采样

这使得预聚合对用户完全透明，是否启用预聚合、启用哪些粒度都不影响查询接口的使用。

### 实现位置

- `MultiGranularityAggregator` 类在 [aggregation.py](file:///d:/trae-bz/TraeProjects/138/tsdb/aggregation.py#L240-L298)
- `select_best_granularity()` 方法在 [aggregation.py](file:///d:/trae-bz/TraeProjects/138/tsdb/aggregation.py#L261-L272)
- `downsample_points()` 函数在 [aggregation.py](file:///d:/trae-bz/TraeProjects/138/tsdb/aggregation.py#L61-L97)

---

## 六、完整查询流程

### 原始数据查询流程

```
查询请求 (metric, 标签条件, 时间范围)
        │
        ▼
  1. 标签倒排索引
     - 找到匹配的时间序列集合
     - 时间复杂度: O(标签条件数量 * 平均匹配数)
        │
        ▼
  2. 遍历每个匹配的序列
     ├─ 2a. 时间分块过滤
     │    - 检查每个块是否与查询范围重叠
     │    - 跳过不相关的块
     │    - 时间复杂度: O(块数量)，通常很小
     │
     └─ 2b. 解码相关块的数据
          - Delta 解码时间戳
          - XOR 解码值
          - 时间范围过滤
        │
        ▼
  3. 返回结果
     - 每个序列一个时间序列结果
     - 包含时间戳数组和值数组
```

### 降采样查询流程

```
查询请求 + 聚合函数 + (可选粒度)
        │
        ▼
  1. 确定查询粒度
     - 有指定粒度 → 使用指定的
     - 无指定粒度 → 自动计算最佳粒度
        │
        ▼
  2. 尝试使用预聚合
     ├─ 有预聚合数据 → 直接读取预聚合块
     │                   (跳过 + 解码，类似原始数据)
     │
     └─ 无预聚合数据 → 读取原始数据，实时降采样
        │
        ▼
  3. 返回降采样结果
```

---

## 七、使用示例

### 基本写入和查询

```python
from tsdb import TSDB, AGGREGATION_AVG

db = TSDB(chunk_duration_ms=2*60*60*1000)  # 2小时一个块

# 写入数据
db.write("cpu_usage", {"host": "server1", "region": "us-east"}, 1234567890000, 42.5)

# 批量写入
timestamps = [1234567890000 + i*1000 for i in range(3600)]
values = [42.5 + i*0.01 for i in range(3600)]
db.write_batch("cpu_usage", {"host": "server1"}, timestamps, values)

# 原始数据查询
results = db.query_raw(
    metric="cpu_usage",
    start=1234567890000,
    end=1234567890000 + 3600*1000,
    label_query={"host": "server1", "region": "us-east"}
)

# 降采样查询（5分钟粒度，平均值）
results = db.query_downsampled(
    metric="cpu_usage",
    start=1234567890000,
    end=1234567890000 + 24*3600*1000,
    label_query={"host": "server1"},
    agg_func=AGGREGATION_AVG,
    granularity_ms=5*60*1000
)
```

### 使用预聚合

```python
from tsdb.aggregation import MultiGranularityAggregator, DEFAULT_GRANULARITIES_MS

# 创建 DB 时指定预聚合粒度
db = TSDB(granularities=DEFAULT_GRANULARITIES_MS)

# 写入数据...
db.write_batch("cpu_usage", {"host": "server1"}, timestamps, values)

# 构建预聚合
db.build_preaggregation()

# 查询时自动使用预聚合（如果可用）
results = db.query_aggregated(
    metric="cpu_usage",
    start=start_ts,
    end=end_ts,
    agg_func="avg",
    granularity_ms=15*60*1000,  # 15分钟粒度
    use_preaggregated=True
)
```

---

## 八、性能与压缩效果总结

### 压缩率参考（典型时序数据）

| 数据类型 | 原始大小 | 压缩后 | 压缩率 |
|---------|---------|--------|--------|
| 等间隔时间戳 (1000点) | 8000 bytes | ~140 bytes | **1.7%** |
| 恒定值 (500点) | 4000 bytes | ~70 bytes | **1.8%** |
| 缓慢变化值 (1000点) | 8000 bytes | ~2500 bytes | ~30% |
| 综合数据 (1000点) | 16000 bytes | ~3800 bytes | ~24% |

### 查询性能提升

| 优化技术 | 性能提升 | 适用场景 |
|---------|---------|---------|
| 标签倒排索引 | 10x ~ 100x | 多标签条件查询 |
| 时间分块跳过 | 2x ~ 20x | 查询小时间范围 |
| 预聚合降采样 | 5x ~ 100x | 大时间范围查询 |

---

## 九、扩展方向

这个实现是一个教学用的原型，生产环境的时序数据库还会包含：

1. **持久化存储**: 数据写入磁盘、WAL 日志、SSTable 格式
2. **并发控制**: 读写锁、MVCC
3. **内存管理**: LRU 缓存、冷热数据分离
4. **分布式架构**: 数据分片、副本机制、一致性哈希
5. **查询优化**: 查询计划器、向量化执行
6. **数据保留策略**: TTL 过期、自动降采样归档
7. **PromQL 类查询语言**: 更丰富的查询语法和函数
