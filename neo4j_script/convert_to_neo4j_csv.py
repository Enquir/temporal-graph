#!/usr/bin/env python3
"""
把 ETempoGraph 使用的边文件（每行 "src dst ts"，'#' 开头为注释）转成
neo4j-admin database import full 所需的 CSV。

顶点编号规则与 temporal_graph.cpp::TemporalGraph::load_from_file 严格一致：
  - 逐行读取，跳过空行和 '#' 行；
  - 取前三个整数 src dst ts，解析失败的行整行跳过（不分配编号）；
  - 先给 src 分配内部编号（首次出现顺序），再给 dst 分配；
  - 所有边原样保留（重边、自环都不去重）。
因此 gen-queries 生成的查询文件里的顶点编号可以直接用于 Neo4j 的 id 属性。

输出（out-dir 下）：
  nodes.csv  表头  :ID,id:long        （:ID 为导入用编号，不存为属性；id 为内部编号属性）
  rels.csv   表头  :START_ID,:END_ID,ts:long

用法：
  python3 convert_to_neo4j_csv.py --data ../data/out.youtube-u-growth-clean.txt \
      --out-dir /home/Enquir/neo4j_csv/yt
"""
import argparse
import os
import sys


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True)
    ap.add_argument("--out-dir", required=True)
    args = ap.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    rels_path = os.path.join(args.out_dir, "rels.csv")
    nodes_path = os.path.join(args.out_dir, "nodes.csv")

    id_map = {}
    n_edges = 0
    n_skipped = 0

    with open(args.data, "r") as fin, open(rels_path, "w", buffering=1 << 20) as frel:
        frel.write(":START_ID,:END_ID,ts:long\n")
        for line in fin:
            if not line.strip() or line[0] == "#":
                continue
            parts = line.split()
            if len(parts) < 3:
                n_skipped += 1
                continue
            try:
                s_raw, d_raw, ts = int(parts[0]), int(parts[1]), int(parts[2])
            except ValueError:
                n_skipped += 1
                continue

            # 与 C++ 一致：先 src 后 dst，首次出现顺序分配
            s = id_map.get(s_raw)
            if s is None:
                s = len(id_map)
                id_map[s_raw] = s
            d = id_map.get(d_raw)
            if d is None:
                d = len(id_map)
                id_map[d_raw] = d

            frel.write(f"{s},{d},{ts}\n")
            n_edges += 1

    with open(nodes_path, "w", buffering=1 << 20) as fn:
        fn.write(":ID,id:long\n")
        for i in range(len(id_map)):
            fn.write(f"{i},{i}\n")

    print(f"vertices={len(id_map)}  edges={n_edges}  skipped_lines={n_skipped}")
    print(f"written: {nodes_path}")
    print(f"written: {rels_path}")
    print("核对：vertices/edges 应与 ETempoGraph ingest 输出的 Vertices/Edges 完全相同。", file=sys.stderr)


if __name__ == "__main__":
    main()
