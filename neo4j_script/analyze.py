#!/usr/bin/env python3
import os
import pandas as pd

OUT_DIR = "results/neo4j_wiki"
A_NOIDX = os.path.join(OUT_DIR, "neo4j_A_noidx.csv")
A_IDX   = os.path.join(OUT_DIR, "neo4j_A_idx.csv")
B_NOIDX = os.path.join(OUT_DIR, "neo4j_B_noidx.csv")
DISK_F  = os.path.join(OUT_DIR, "neo4j_disk_usage.csv")

print("=" * 110)
print("               WIKI-EN (25M EDGES) NEO4J COMPLETE BENCHMARK REPORT")
print("=" * 110)

# -------------------------------------------------------------
# 1. 实验 C：存储磁盘占用
# -------------------------------------------------------------
if os.path.exists(DISK_F):
    print("\n### 1. 实验 C：存储磁盘物理占用 (Disk Footprint) ###")
    print("-" * 110)
    df_d = pd.read_csv(DISK_F)
    for _, row in df_d.iterrows():
        b = row["bytes"]
        print(f"  - [{row['tag']:<15}]: {b:,} 字节  ({b / (1024**2):.2f} MiB / {b / (1024**3):.2f} GiB)")
    print("-" * 110)

# -------------------------------------------------------------
# 2. 实验 A：快照子图扫描 (无索引 vs 有索引)
# -------------------------------------------------------------
print("\n### 2. 实验 A：快照子图扫描 (15, 60, 180 天跨度) ###")
print("-" * 110)
print(f"{'跨度(天)':<8} | {'模式':<8} | {'切片数':<6} | {'平均边数':<12} | {'客户端耗时(ms)':<16} | {'服务端耗时(ms)':<16} | {'物理读盘(MB)':<14} | {'单次I/O大小'}")
print("-" * 110)

if os.path.exists(A_NOIDX):
    df_a_noidx = pd.read_csv(A_NOIDX)
    for span, g in df_a_noidx.groupby("span_days"):
        print(f"{span:<8.1f} | {'无索引':<8} | {len(g):<6} | {g['edges_returned'].mean():<12.1f} | "
              f"{g['elapsed_ms_client'].mean():<16.2f} | {g['elapsed_ms_consumed'].mean():<16.2f} | "
              f"{g['phys_read_mb'].mean():<14.2f} | {g['avg_req_kb'].mean():.1f} KB")

print("-" * 110)

if os.path.exists(A_IDX):
    df_a_idx = pd.read_csv(A_IDX)
    for span, g in df_a_idx.groupby("span_days"):
        print(f"{span:<8.1f} | {'有索引':<8} | {len(g):<6} | {g['edges_returned'].mean():<12.1f} | "
              f"{g['elapsed_ms_client'].mean():<16.2f} | {g['elapsed_ms_consumed'].mean():<16.2f} | "
              f"{g['phys_read_mb'].mean():<14.2f} | {g['avg_req_kb'].mean():.1f} KB")
print("-" * 110)

# -------------------------------------------------------------
# 3. 实验 B：4-Hop 时态多跳遍历 (400 条完整测试)
# -------------------------------------------------------------
if os.path.exists(B_NOIDX):
    df_b = pd.read_csv(B_NOIDX)
    # 过滤掉可能的 error 哨兵行（如果中途有报错重试）
    valid_b = df_b[~df_b["terminate_reason"].str.startswith("error", na=False)]
    
    print("\n### 3. 实验 B：4-Hop 时态多跳遍历 (Wiki-en 完整 400 条查询) ###")
    print("-" * 110)
    print(f"  有效查询总数:       {len(valid_b)} / 400")
    print(f"  平均客户端耗时:     {valid_b['elapsed_ms_client'].mean():.2f} ms ({valid_b['elapsed_ms_client'].mean()/1000.0:.2f} 秒)")
    print(f"  平均服务端耗时:     {valid_b['elapsed_ms_consumed'].mean():.2f} ms ({valid_b['elapsed_ms_consumed'].mean()/1000.0:.2f} 秒)")
    print(f"  平均物理读盘量:     {valid_b['phys_read_mb'].mean():.2f} MB ({valid_b['phys_read_mb'].mean()/1024.0:.2f} GB)")
    print(f"  平均访问节点数:     {valid_b['nodes_visited'].mean():.1f}")
    print(f"  平均有效跳数:       {valid_b['effective_hops'].mean():.2f}")
    print("-" * 110)
    print("  终止原因统计分布:")
    for reason, cnt in valid_b["terminate_reason"].value_counts().items():
        print(f"    - {reason:<22}: {cnt} 次 ({cnt/len(valid_b)*100:.1f}%)")
    print("-" * 110)

print("\n[统计完成] 所有指标均已提取就绪！\n")