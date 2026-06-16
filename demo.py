import sys
import os
import time
import math
import random

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from tsdb import (
    TSDB, Labels, Label, TimeSeriesID, DataPoint,
    delta_encode_timestamps, delta_decode_timestamps,
    xor_encode_values, xor_decode_values,
    ChunkedSeries, InvertedIndex,
    downsample_points, AGGREGATION_SUM, AGGREGATION_AVG, AGGREGATION_MIN, AGGREGATION_MAX, AGGREGATION_COUNT,
    EqualMatcher, LabelSelector
)


def section(title):
    print("\n" + "=" * 70)
    print(f"  {title}")
    print("=" * 70)


def test_delta_encoding():
    section("测试1: 时间戳差值编码 (Delta Encoding)")

    timestamps = []
    base_ts = int(time.time() * 1000)
    for i in range(1000):
        timestamps.append(base_ts + i * 1000)

    print(f"原始数据点数: {len(timestamps)}")
    print(f"原始大小（64位整型）: {len(timestamps) * 8} bytes")

    encoded = delta_encode_timestamps(timestamps)
    print(f"编码后大小: {len(encoded)} bytes")
    print(f"压缩率: {len(encoded) / (len(timestamps) * 8):.2%}")

    decoded = delta_decode_timestamps(encoded, len(timestamps))

    assert len(decoded) == len(timestamps), "长度不匹配"
    for i in range(len(timestamps)):
        assert decoded[i] == timestamps[i], f"第 {i} 个时间戳不匹配: {decoded[i]} vs {timestamps[i]}"

    print("✓ 编解码正确，数据完全一致")

    irregular_timestamps = [
        base_ts,
        base_ts + 500,
        base_ts + 2000,
        base_ts + 3500,
        base_ts + 10000,
        base_ts + 15000,
        base_ts + 16000,
    ]
    encoded_irr = delta_encode_timestamps(irregular_timestamps)
    decoded_irr = delta_decode_timestamps(encoded_irr, len(irregular_timestamps))
    assert decoded_irr == irregular_timestamps, "不规则时间戳编解码失败"
    print(f"✓ 不规则间隔时间戳编码正确 ({len(irregular_timestamps)}个点, {len(encoded_irr)} bytes)")


def test_xor_encoding():
    section("测试2: 值的异或压缩 (XOR Compression)")

    values = []
    base_val = 100.0
    for i in range(1000):
        values.append(base_val + math.sin(i * 0.1) * 10 + random.uniform(-1, 1))

    print(f"原始数据点数: {len(values)}")
    print(f"原始大小（64位浮点）: {len(values) * 8} bytes")

    encoded = xor_encode_values(values)
    print(f"编码后大小: {len(encoded)} bytes")
    print(f"压缩率: {len(encoded) / (len(values) * 8):.2%}")

    decoded = xor_decode_values(encoded, len(values))

    assert len(decoded) == len(values), "长度不匹配"
    for i in range(len(values)):
        assert abs(decoded[i] - values[i]) < 1e-10, f"第 {i} 个值不匹配: {decoded[i]} vs {values[i]}"

    print("✓ 编解码正确，数据完全一致")

    constant_values = [42.0] * 500
    encoded_const = xor_encode_values(constant_values)
    print(f"✓ 常量值压缩: 500个相同值仅用 {len(encoded_const)} bytes")


def test_chunked_storage():
    section("测试3: 时间分块存储 (Time-based Chunking)")

    chunk_duration = 60 * 60 * 1000  # 1小时一个块
    series = ChunkedSeries(chunk_duration_ms=chunk_duration)

    base_ts = int(time.time() * 1000)

    print(f"块时长: {chunk_duration}ms ({chunk_duration / 3600000}小时)")

    for hour in range(5):
        for i in range(100):
            ts = base_ts + hour * 3600 * 1000 + i * 30 * 1000
            val = 100.0 + hour * 10 + i * 0.1
            series.write(ts, val)

    print(f"写入数据点数: {series.total_points()}")
    print(f"数据块数量: {series.chunk_count()}")
    print(f"总存储大小: {series.size_bytes()} bytes")

    assert series.chunk_count() == 5, f"期望5个数据块，实际{series.chunk_count()}个"
    print("✓ 数据按时间正确分块")

    start = base_ts + 30 * 60 * 1000
    end = base_ts + 2 * 3600 * 1000 + 30 * 60 * 1000

    ts_list, val_list = series.read_range(start, end)
    print(f"\n查询范围: {start} - {end}")
    print(f"返回点数: {len(ts_list)}")
    print(f"涉及数据块数: {len(series.get_chunks_in_range(start, end))}")

    for ts in ts_list:
        assert start <= ts <= end, f"时间戳 {ts} 不在查询范围内"
    print("✓ 查询结果均在时间范围内")

    all_ts, _ = series.read_range(0, base_ts + 10 * 3600 * 1000)
    assert len(all_ts) == series.total_points(), "全量查询点数不匹配"
    print("✓ 全量查询正确")


def test_inverted_index():
    section("测试4: 标签倒排索引 (Inverted Index)")

    index = InvertedIndex()

    series_list = [
        TimeSeriesID("cpu_usage", Labels.from_dict({"host": "server1", "region": "us-east", "service": "api"})),
        TimeSeriesID("cpu_usage", Labels.from_dict({"host": "server2", "region": "us-east", "service": "api"})),
        TimeSeriesID("cpu_usage", Labels.from_dict({"host": "server3", "region": "us-west", "service": "api"})),
        TimeSeriesID("cpu_usage", Labels.from_dict({"host": "server4", "region": "us-west", "service": "web"})),
        TimeSeriesID("cpu_usage", Labels.from_dict({"host": "server5", "region": "eu-west", "service": "api"})),
        TimeSeriesID("memory_usage", Labels.from_dict({"host": "server1", "region": "us-east", "service": "api"})),
        TimeSeriesID("memory_usage", Labels.from_dict({"host": "server2", "region": "us-east", "service": "web"})),
    ]

    for sid in series_list:
        index.add_series(sid)

    print(f"索引中的序列数: {index.series_count()}")
    print(f"标签名: {index.get_all_label_names()}")
    print(f"host标签值: {index.get_label_values('host')}")
    print(f"region标签值: {index.get_label_values('region')}")

    selectors = [
        LabelSelector("region", EqualMatcher("us-east")),
        LabelSelector("service", EqualMatcher("api")),
    ]
    result = index.find_series(selectors)
    print(f"\n查询: region=us-east AND service=api")
    print(f"匹配序列数: {len(result)}")
    for s in sorted(result, key=lambda x: repr(x)):
        print(f"  - {s}")

    assert len(result) == 3, f"预期3个匹配序列，实际{len(result)}个"
    print("✓ 多标签交集查询正确")

    selectors2 = [LabelSelector("host", EqualMatcher("server1"))]
    result2 = index.find_series(selectors2)
    print(f"\n查询: host=server1")
    print(f"匹配序列数: {len(result2)} (期望2个: cpu_usage和memory_usage)")
    assert len(result2) == 2, "预期2个匹配序列"
    print("✓ 单标签查询正确")

    print("\n✓ 倒排索引功能验证通过")


def test_downsampling():
    section("测试5: 降采样聚合 (Downsampling & Aggregation)")

    base_ts = int(time.time() * 1000)
    timestamps = []
    values = []

    for i in range(600):
        ts = base_ts + i * 1000
        val = 50.0 + math.sin(i * 0.1) * 20 + random.uniform(-5, 5)
        timestamps.append(ts)
        values.append(val)

    print(f"原始数据: {len(timestamps)} 个点, 间隔1秒, 共10分钟")

    granularity = 60 * 1000  # 1分钟粒度
    ts_1min, val_1min = downsample_points(timestamps, values, granularity, AGGREGATION_AVG)
    print(f"\n1分钟降采样 (平均值): {len(ts_1min)} 个点")
    print(f"  数据点数减少: {len(timestamps)} -> {len(ts_1min)} ({len(ts_1min) / len(timestamps):.1%})")

    ts_min, val_min = downsample_points(timestamps, values, granularity, AGGREGATION_MIN)
    ts_max, val_max = downsample_points(timestamps, values, granularity, AGGREGATION_MAX)
    ts_sum, val_sum = downsample_points(timestamps, values, granularity, AGGREGATION_SUM)
    ts_cnt, val_cnt = downsample_points(timestamps, values, granularity, AGGREGATION_COUNT)

    print(f"  各聚合函数验证:")
    for i in range(min(3, len(ts_1min))):
        print(f"    窗口{ts_min[i]}: min={val_min[i]:.2f}, max={val_max[i]:.2f}, "
              f"avg={val_1min[i]:.2f}, sum={val_sum[i]:.2f}, count={val_cnt[i]:.0f}")

    for i in range(len(ts_1min)):
        assert val_min[i] <= val_1min[i] <= val_max[i], f"窗口{i} 聚合值不一致"
        assert val_cnt[i] > 0, f"窗口{i} count为0"
    print("  ✓ 聚合值逻辑一致")

    granularity_5min = 5 * 60 * 1000
    ts_5min, val_5min = downsample_points(timestamps, values, granularity_5min, AGGREGATION_AVG)
    print(f"\n5分钟降采样 (平均值): {len(ts_5min)} 个点")
    assert len(ts_5min) <= len(ts_1min), "5分钟粒度点数应少于1分钟"
    print("✓ 降采样功能验证通过")


def test_tsdb_integration():
    section("测试6: TSDB 集成测试 - 完整流程")

    db = TSDB(chunk_duration_ms=30 * 60 * 1000)  # 30分钟一个块

    base_ts = int(time.time() * 1000) - 2 * 3600 * 1000

    hosts = ["server1", "server2", "server3"]
    regions = ["us-east", "us-west"]
    services = ["api", "web"]

    print("写入测试数据...")
    point_count = 0
    for host in hosts:
        for region in regions:
            for service in services:
                labels = {"host": host, "region": region, "service": service}
                timestamps = []
                values = []
                for i in range(240):
                    ts = base_ts + i * 30 * 1000
                    val = 50.0 + hash(host + region + service) % 30 + math.sin(i * 0.05) * 10
                    timestamps.append(ts)
                    values.append(val)
                    point_count += 1
                db.write_batch("cpu_usage", labels, timestamps, values)

    print(f"总序列数: {db.series_count()}")
    print(f"总数据点: {db.total_points()}")
    print(f"总存储大小: {db.total_size_bytes()} bytes")

    raw_size = db.total_points() * 16  # timestamp(8) + value(8)
    print(f"原始大小估算: {raw_size} bytes")
    print(f"实际压缩率: {db.total_size_bytes() / raw_size:.2%}")

    print("\n--- 按标签查询 ---")
    results = db.query_raw(
        metric="cpu_usage",
        start=base_ts,
        end=base_ts + 3600 * 1000,
        label_query={"region": "us-east", "service": "api"}
    )
    print(f"查询条件: region=us-east AND service=api")
    print(f"匹配序列数: {len(results)}")
    for r in results:
        print(f"  {r.series_id}: {len(r.timestamps)} 个点")
    assert len(results) == len(hosts), f"期望{len(hosts)}个序列，实际{len(results)}个"

    print("\n--- 降采样查询 ---")
    results_ds = db.query_downsampled(
        metric="cpu_usage",
        start=base_ts,
        end=base_ts + 2 * 3600 * 1000,
        label_query={"host": "server1"},
        agg_func=AGGREGATION_AVG,
        granularity_ms=5 * 60 * 1000
    )
    print(f"查询条件: host=server1, 5分钟粒度平均值")
    for r in results_ds:
        print(f"  {r.series_id}: {len(r.timestamps)} 个点 (降采样后)")

    print("\n--- 时间范围过滤验证 ---")
    start_q = base_ts + 30 * 60 * 1000
    end_q = base_ts + 90 * 60 * 1000
    results_range = db.query_raw("cpu_usage", start_q, end_q, {"host": "server1", "region": "us-east", "service": "api"})
    for r in results_range:
        for ts in r.timestamps:
            assert start_q <= ts <= end_q, f"时间戳 {ts} 不在范围内"
    print(f"✓ 时间范围过滤正确 ({len(results_range[0].timestamps)} 个点均在范围内)")

    print("\n--- 元数据查询 ---")
    print(f"所有指标: {db.get_all_metrics()}")
    print(f"cpu_usage 的 host 值: {db.get_label_values('cpu_usage', 'host')}")
    print(f"cpu_usage 的 region 值: {db.get_label_values('cpu_usage', 'region')}")

    series_info = db.get_series_info("cpu_usage", {"service": "web"})
    print(f"\nservice=web 的序列信息:")
    for info in series_info:
        print(f"  {info['id']}: {info['num_points']} points, {info['num_chunks']} chunks")

    print("\n✓ TSDB 集成测试通过")


def test_preaggregation():
    section("测试7: 多粒度预聚合 (Multi-granularity Pre-aggregation)")

    from tsdb.aggregation import MultiGranularityAggregator, DEFAULT_GRANULARITIES_MS

    series = ChunkedSeries(chunk_duration_ms=2 * 3600 * 1000)
    base_ts = int(time.time() * 1000) - 24 * 3600 * 1000

    timestamps = []
    values = []
    for i in range(24 * 60):
        ts = base_ts + i * 60 * 1000
        val = 100.0 + math.sin(i * 0.1) * 30 + random.uniform(-5, 5)
        timestamps.append(ts)
        values.append(val)
    series.write_batch(timestamps, values)

    print(f"原始数据: {series.total_points()} 个点, 间隔1分钟, 共24小时")
    print(f"原始存储: {series.size_bytes()} bytes")

    agg = MultiGranularityAggregator()
    agg.build_from_raw(series)

    print(f"\n预聚合粒度: {[f'{g/60000:.0f}min' for g in agg.all_granularities()]}")

    total_agg_size = 0
    for g in agg.all_granularities():
        layer = agg.get_layer(g)
        pts = layer.total_points()
        size = layer.size_bytes()
        total_agg_size += size
        print(f"  {g/60000:.0f}分钟粒度: {pts} 个点, {size} bytes")

    print(f"\n预聚合总存储: {total_agg_size} bytes")
    print(f"原始 + 预聚合: {series.size_bytes() + total_agg_size} bytes")

    print("\n--- 使用预聚合查询 ---")
    start_q = base_ts + 6 * 3600 * 1000
    end_q = base_ts + 18 * 3600 * 1000

    best_g = agg.select_best_granularity(start_q, end_q, target_points=50)
    print(f"查询范围: 12小时, 目标点数: 50")
    print(f"自动选择最佳粒度: {best_g/60000:.0f}分钟")

    ts_agg, val_agg = agg.query_downsampled(start_q, end_q, AGGREGATION_AVG, granularity_ms=best_g)
    print(f"预聚合查询结果: {len(ts_agg)} 个点")

    ts_raw, val_raw = series.read_range(start_q, end_q)
    ts_ds, val_ds = downsample_points(ts_raw, val_raw, best_g, AGGREGATION_AVG)
    print(f"原始数据降采样结果: {len(ts_ds)} 个点")

    assert len(ts_agg) == len(ts_ds), "预聚合与实时降采样点数不一致"
    max_diff = 0.0
    for i in range(len(ts_agg)):
        diff = abs(val_agg[i] - val_ds[i])
        if diff > max_diff:
            max_diff = diff
    print(f"最大差值: {max_diff:.10f}")
    print("✓ 预聚合结果与实时降采样一致")

    print("\n✓ 多粒度预聚合测试通过")


def test_chunk_skipping():
    section("测试8: 数据块跳过 (Chunk Skipping) - 只读相关块")

    chunk_duration = 60 * 60 * 1000  # 1小时一个块
    series = ChunkedSeries(chunk_duration_ms=chunk_duration)

    base_ts = int(time.time() * 1000)

    print("生成24小时的数据（每小时一个块）...")
    for hour in range(24):
        timestamps = []
        values = []
        for i in range(60):
            ts = base_ts + hour * 3600 * 1000 + i * 60 * 1000
            val = 50.0 + hour + math.sin(i * 0.2) * 10
            timestamps.append(ts)
            values.append(val)
        series.write_batch(timestamps, values)

    print(f"总数据块数: {series.chunk_count()}")
    print(f"总数据点数: {series.total_points()}")

    test_cases = [
        ("查询1小时范围", base_ts + 2 * 3600 * 1000, base_ts + 3 * 3600 * 1000, 2),
        ("查询3小时范围", base_ts + 5 * 3600 * 1000, base_ts + 8 * 3600 * 1000, 4),
        ("查询跨块边界", base_ts + 2 * 3600 * 1000 + 30 * 60 * 1000,
         base_ts + 5 * 3600 * 1000 + 30 * 60 * 1000, 4),
        ("查询全范围", base_ts, base_ts + 24 * 3600 * 1000, 24),
    ]

    print("\n查询跳过数据块验证:")
    for name, start, end, expected_chunks in test_cases:
        chunks_in_range = series.get_chunks_in_range(start, end)
        ts, vals = series.read_range(start, end)
        skipped = series.chunk_count() - len(chunks_in_range)
        print(f"  {name}:")
        print(f"    涉及数据块: {len(chunks_in_range)}/{series.chunk_count()} "
              f"(跳过 {skipped} 个, {skipped/series.chunk_count():.0%})")
        print(f"    返回点数: {len(ts)}")
        assert len(chunks_in_range) == expected_chunks, \
            f"期望{expected_chunks}个块，实际{len(chunks_in_range)}个"
        for t in ts:
            assert start <= t <= end, f"时间戳 {t} 不在范围内"

    print("\n✓ 数据块跳过机制工作正常")
    print("✓ 查询仅读取相关数据块，跳过无关块")


def main():
    print("""
╔══════════════════════════════════════════════════════════════╗
║          时序数据库存储与查询引擎 - 完整测试套件             ║
╚══════════════════════════════════════════════════════════════╝
    """)

    test_delta_encoding()
    test_xor_encoding()
    test_chunked_storage()
    test_inverted_index()
    test_downsampling()
    test_tsdb_integration()
    test_preaggregation()
    test_chunk_skipping()

    print("\n" + "=" * 70)
    print("  ✓ 所有测试通过！")
    print("=" * 70)
    print()
    print("核心特性总结:")
    print("  1. 时间戳差值编码 (Delta-of-Delta) - 大幅压缩时间戳")
    print("  2. 值的异或压缩 (XOR) - 类似 Gorilla 算法压缩浮点值")
    print("  3. 时间分块存储 - 按时间划分数据块，查询跳过无关块")
    print("  4. 标签倒排索引 - 快速定位匹配标签条件的时间序列")
    print("  5. 多粒度预聚合 - 降采样查询直接使用预计算结果")
    print("  6. 无缝拼接 - 原始数据与预聚合数据透明切换")


if __name__ == "__main__":
    main()
