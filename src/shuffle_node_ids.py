#!/usr/bin/env python3
"""
生成一份"节点 ID 被随机打乱"的边列表副本，用来做因果验证：
  「flickr 上 none 赢过 causal/static，是不是因为原始节点 ID 顺序
   本身就编码了爬虫轨迹留下的拓扑局部性」

做法：
  - 读取原始边列表 (src dst timestamp)
  - 收集全部出现过的节点 ID，生成一个随机置换 old_id -> new_id（双射，值域不变）
  - 对每一条边，把 src/dst 替换成对应的 new_id；
    timestamp 和边在文件里的先后顺序【完全不变】
  - 结果：拓扑结构（谁连谁）、每条边发生的时间、时间上的先后关系，全部严格保持
    原样；唯一被抹掉的是"节点编号本身携带的额外信息"（比如爬虫发现顺序）。

为什么不需要改你的 C++ 代码：
  这一步只是换了一份输入 .txt 文件。你的 TemporalGraph::load_from_file 拿到这份
  新文件后，会照常按"首次出现顺序"重新分配内部 ID——这个重映射逻辑本身完全没变，
  只是现在"首次出现顺序"对应的是被打乱后的随机顺序，不再是原始爬虫轨迹顺序。
  之后 ingest / 三种 reorder 策略 / benchmark-multihop 全部照旧调用，不用碰一行代码。

预期结果（如果"爬虫顺序=局部性"假设成立）：
  - none 在 shuffled 数据上的 chunk_reads 应该明显变差（打乱后不再有免费局部性）
  - causal_bfds（以及/或 static_bfds）应该反超 none
    —— 因为"排序会破坏一份本来就很好的顺序"这个劣势不再存在，
       causal_bfds 基于真实拓扑+时间结构计算出的排序才能体现出它本该有的收益
  如果打乱后 causal_bfds 依然打不过 none，说明问题不是 ID 局部性，
  需要往别的方向排查（比如时间窗口划分方式、buffer-size 参数等）。

用法：
  python3 shuffle_node_ids.py <原始edge_list文件> <输出文件路径> [--seed 42]

依赖：pandas, numpy（如果没装：pip install pandas numpy）
"""
import argparse
import numpy as np
import pandas as pd


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input_path")
    parser.add_argument("output_path")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    print(f"读取 {args.input_path} ...")
    # 假设格式是 空格/tab 分隔的 "src dst timestamp"，无表头
    # 如果你的原始文件是逗号分隔或者有表头，改一下 sep / header 参数即可
    df = pd.read_csv(
        args.input_path, 
        sep=r"\s+", 
        header=None,
        names=["src", "dst", "timestamp"], 
        engine="c",
        comment="#",        # 过滤掉以 # 开头的注释和表头行
        low_memory=False    # 禁用分块读取，直接一次性载入，避开合并 Bug
    )
    print(f"共 {len(df)} 条边")

    all_ids = pd.unique(pd.concat([df["src"], df["dst"]], ignore_index=True))
    print(f"共 {len(all_ids)} 个唯一节点 ID")

    rng = np.random.default_rng(args.seed)
    shuffled_ids = all_ids.copy()
    rng.shuffle(shuffled_ids)
    id_map = dict(zip(all_ids, shuffled_ids))

    print("应用随机置换（src/dst 重新贴标签，拓扑结构与时间戳严格不变）...")
    df["src"] = df["src"].map(id_map)
    df["dst"] = df["dst"].map(id_map)

    print(f"写出 {args.output_path} ...")
    df.to_csv(args.output_path, sep=" ", header=False, index=False)
    print("完成。可以直接把这份文件当新数据集，走一遍原来的 ingest + benchmark 流程。")


if __name__ == "__main__":
    main()