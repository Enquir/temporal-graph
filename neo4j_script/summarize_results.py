#!/usr/bin/env python3
import pandas as pd
import os

a_path = "results/neo4j/neo4j_A_noidx.csv"
b_path = "results/neo4j/neo4j_B_noidx.csv"

print("=" * 80)
print("            NEO4J BASELINE PERFORMANCE SUMMARY REPORT")
print("=" * 80)

if os.path.exists(a_path):
    df_a = pd.read_csv(a_path)
    print("\n### 表 1：实验 A (快照子图扫描) - 按时间跨度分档 ###")
    print("-" * 80)
    print(f"{'跨度 (天)':<10} | {'平均边数':<12} | {'客户端耗时 (ms)':<16} | {'服务端耗时 (ms)':<16} | {'物理读盘 (MB)':<14}")
    print("-" * 80)
    for span, g in df_a.groupby("span_days"):
        print(f"{span:<10.1f} | {g['edges_returned'].mean():<12.1f} | {g['elapsed_ms_client'].mean():<16.2f} | {g['elapsed_ms_consumed'].mean():<16.2f} | {g['phys_read_mb'].mean():<14.2f}")
    print("-" * 80)

if os.path.exists(b_path):
    df_b = pd.read_csv(b_path)
    print("\n### 表 2：实验 B (4-Hop 时态多跳遍历) - 250 条查询总体均值 ###")
    print("-" * 80)
    print(f"总查询数:          {len(df_b)}")
    print(f"平均客户端总耗时:  {df_b['elapsed_ms_client'].mean():.2f} ms ({df_b['elapsed_ms_client'].mean()/1000.0:.2f} s)")
    print(f"平均服务端执行耗时:{df_b['elapsed_ms_consumed'].mean():.2f} ms ({df_b['elapsed_ms_consumed'].mean()/1000.0:.2f} s)")
    print(f"平均物理读盘量:    {df_b['phys_read_mb'].mean():.2f} MB ({df_b['phys_read_mb'].mean()/1024.0:.2f} GB)")
    print(f"平均访问节点数:    {df_b['nodes_visited'].mean():.1f}")
    print(f"平均有效跳数:      {df_b['effective_hops'].mean():.2f}")
    print("-" * 80)
    print("终止原因分布:")
    for reason, cnt in df_b["terminate_reason"].value_counts().items():
        print(f"  - {reason:<22}: {cnt} 次 ({cnt/len(df_b)*100:.1f}%)")
    print("-" * 80)