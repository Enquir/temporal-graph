#!/usr/bin/env python3
import os
import pandas as pd

A_NOIDX = "results/neo4j/neo4j_A_noidx.csv"
A_IDX = "results/neo4j/neo4j_A_idx.csv"
B_NOIDX = "results/neo4j/neo4j_B_noidx.csv"

print("=" * 105)
print("            NEO4J BASELINE COMPLETE EVALUATION SUMMARY REPORT")
print("=" * 105)

# ============================================================
# 1. 实验 A 对比：无索引 vs 有索引 (按 3, 10, 30 天分档汇总)
# ============================================================
print("\n### 表 1：实验 A (快照子图扫描) - 无索引 vs 有索引 对比 ###")
print("-" * 105)
print(f"{'跨度':<6} | {'模式':<8} | {'样本数':<6} | {'平均边数':<12} | {'客户端耗时(ms)':<15} | {'服务端耗时(ms)':<15} | {'物理读盘(MB)':<14} | {'单次请求大小'}")
print("-" * 105)

if os.path.exists(A_NOIDX):
    df_a_noidx = pd.read_csv(A_NOIDX)
    for span, g in df_a_noidx.groupby("span_days"):
        print(f"{span:<6.1f} | {'无索引':<8} | {len(g):<6} | {g['edges_returned'].mean():<12.1f} | "
              f"{g['elapsed_ms_client'].mean():<15.2f} | {g['elapsed_ms_consumed'].mean():<15.2f} | "
              f"{g['phys_read_mb'].mean():<14.2f} | {g['avg_req_kb'].mean():.1f} KB")

print("-" * 105)

if os.path.exists(A_IDX):
    df_a_idx = pd.read_csv(A_IDX)
    for span, g in df_a_idx.groupby("span_days"):
        print(f"{span:<6.1f} | {'有索引':<8} | {len(g):<6} | {g['edges_returned'].mean():<12.1f} | "
              f"{g['elapsed_ms_client'].mean():<15.2f} | {g['elapsed_ms_consumed'].mean():<15.2f} | "
              f"{g['phys_read_mb'].mean():<14.2f} | {g['avg_req_kb'].mean():.1f} KB")
print("-" * 105)


# ============================================================
# 2. 实验 B 对比：多跳时态遍历 (250 条查询全局统计)
# ============================================================
if os.path.exists(B_NOIDX):
    df_b = pd.read_csv(B_NOIDX)
    print("\n### 表 2：实验 B (4-Hop 时态多跳遍历) - 250 条查询总体表现 ###")
    print("-" * 105)
    print(f"总查询数:            {len(df_b)}")
    print(f"平均客户端耗时:      {df_b['elapsed_ms_client'].mean():.2f} ms ({df_b['elapsed_ms_client'].mean()/1000.0:.2f} s)")
    print(f"平均真实计算耗时:    {df_b['elapsed_ms_consumed'].mean():.2f} ms ({df_b['elapsed_ms_consumed'].mean()/1000.0:.2f} s)")
    print(f"平均物理读盘量:      {df_b['phys_read_mb'].mean():.2f} MB ({df_b['phys_read_mb'].mean()/1024.0:.2f} GB)")
    print(f"平均访问节点数:      {df_b['nodes_visited'].mean():.1f}")
    print(f"平均有效跳数:        {df_b['effective_hops'].mean():.2f}")
    print("-" * 105)
    print("终止原因分布:")
    for reason, cnt in df_b["terminate_reason"].value_counts().items():
        print(f"  - {reason:<22}: {cnt} 次 ({cnt/len(df_b)*100:.1f}%)")
    print("-" * 105)

print("\n分析完成！")