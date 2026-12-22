#!/usr/bin/env python3
"""
Neo4j 对比实验：本地汇总脚本。只读你本机已有的结果文件，输出一份 Markdown 汇总
（约几十行），把这份汇总贴回来即可，不需要上传原始 CSV / 报告。

它做五件事：
  1. 实验 A：Neo4j 有/无 ts 索引的时间范围边提取，按跨度汇总读取量、延迟、每边字节数；
     同时从 6.4 的汇总 CSV 取我们系统主配置窗口的 Q2 读取量/延迟，给出比值。
  2. 实验 B：Neo4j 多跳遍历汇总（含终止原因分布）；并从我们系统的 final report 里取
     指定 seed 的 Hop N 行（各重排策略），给出比值。
  3. 实验 C：磁盘占用（去重、按标签识别 etempograph / 无索引 / 有索引），给出比值；
     可选地直接对我们系统的存储目录重新量一次（扣掉 chunk_structural_hotness.bin）。
  4. 核对：A/B 的重复行、B 的 qid 缺失/重复、时间范围 json。
  5. 所有警告集中打印在末尾。

用法示例（YouTube）：
  python3 summarize_neo4j_compare.py --name youtube \
      --neo-dir results/neo4j \
      --buffer-dir results/buffer_sweep --buffer-key youtube --main-buffer 1000000 \
      --report ~/Desktop/t-graph/整理好的实验结果/q1-direct_io/youtube-test/seed1_42/final_report_youtube_multi_hop.txt \
      --hop 4 --seed 42 \
      --our-storage-dir storage_youtube_t_bfds

用法示例（Wiki-en）：
  python3 summarize_neo4j_compare.py --name wiki \
      --neo-dir results/neo4j_wiki \
      --buffer-dir results/buffer_sweep --buffer-key wiki_en --main-buffer 2000000 \
      --report <Wiki 400 条的 final report 路径> --hop 4 --seed 42 \
      --time-json results/buffer_sweep/time_range_wiki_en.json

--buffer-key 是 buffer_sweep_summary_{key}_delta*d_span*d.csv 里的 {key}。
所有路径参数都可省略，省略的部分会跳过。
"""
import argparse
import csv
import glob
import json
import os
import re
import sys
from collections import Counter, defaultdict

MIB = 1048576.0


# ---------------------------------------------------------------- 小工具
def fnum(x, default=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else float("nan")


def isnan(x):
    return x is None or x != x


def fmt(x, nd=2):
    if isnan(x):
        return "-"
    return f"{x:,.{nd}f}"


def ratio(a, b):
    if isnan(a) or isnan(b) or b == 0:
        return None
    return a / b


def fmt_ratio(r):
    return "-" if r is None else f"{r:.2f}x"


def read_csvs(paths):
    rows = []
    for p in paths:
        with open(p, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                r["_file"] = os.path.basename(p)
                rows.append(r)
    return rows


def md_table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |",
             "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        lines.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(lines)


def is_noidx(g):
    g = (g or "").lower()
    return g.startswith("no") or "noidx" in g or "no_idx" in g


def span_str(s):
    if s is None:
        return "?"
    return str(int(s)) if float(s).is_integer() else str(s)


# ---------------------------------------------------------------- 实验 A
def summarize_neo_A(neo_dir, out, warns):
    paths = sorted(glob.glob(os.path.join(neo_dir, "neo4j_A_*.csv")))
    if not paths:
        warns.append(f"A: 没找到 {neo_dir}/neo4j_A_*.csv")
        return {}
    rows = read_csvs(paths)
    uniq, dup = {}, 0
    for r in rows:
        key = (r.get("group"), r.get("span_days"), r.get("range_id"), r.get("repeat_idx"))
        if key in uniq:
            dup += 1
        uniq[key] = r
    if dup:
        warns.append(f"A: {dup} 行重复（同 group/span/range_id/repeat_idx），已保留后出现的")

    groups = defaultdict(list)
    for r in uniq.values():
        groups[(r.get("group"), fnum(r.get("span_days")))].append(r)

    stats, table = {}, []
    order = sorted(groups, key=lambda k: (not is_noidx(k[0]), k[0] or "", k[1] if k[1] is not None else 0))
    for (g, span) in order:
        rs = groups[(g, span)]
        ok = [r for r in rs if (fnum(r.get("phys_read_mb")) is not None and fnum(r.get("phys_read_mb")) >= 0)]
        if len(ok) < len(rs):
            warns.append(f"A: group={g} span={span_str(span)} 有 {len(rs) - len(ok)} 行 phys_read_mb 缺失或为负，已排除")
        edges = [fnum(r.get("edges_returned"), 0.0) for r in ok]
        reads = [fnum(r["phys_read_mb"]) for r in ok]
        cl = [fnum(r.get("elapsed_ms_client")) for r in ok]
        sv = [fnum(r.get("elapsed_ms_server")) for r in ok]
        tot_edges = sum(edges)
        bpe = (sum(reads) * MIB / tot_edges) if tot_edges else None
        st = dict(n=len(ok), edges=mean(edges), read=mean(reads), client=mean(cl),
                  server=mean(sv), bpe=bpe,
                  rmin=min(reads) if reads else None, rmax=max(reads) if reads else None)
        stats[(g, span)] = st
        table.append([g, span_str(span), st["n"], fmt(st["edges"], 1), fmt(st["read"]),
                      f"{fmt(st['rmin'])}~{fmt(st['rmax'])}", fmt(st["client"]), fmt(st["server"]),
                      fmt(bpe, 1)])
    out.append("## 实验 A：Neo4j 时间范围边提取（count-only）")
    out.append(md_table(["group", "跨度(天)", "范围数", "平均边数", "读取量 MB", "读取量 min~max",
                         "客户端 ms", "服务端 ms", "字节/边"], table))
    return stats


def summarize_ours_A(buffer_dir, key, main_buffer, warns):
    if not buffer_dir or main_buffer is None:
        return {}
    pat = os.path.join(buffer_dir, f"buffer_sweep_summary_{key}_delta*.csv") if key \
        else os.path.join(buffer_dir, "buffer_sweep_summary_*.csv")
    paths = sorted(glob.glob(pat))
    if not paths:
        warns.append(f"我们系统 A: 没找到 {pat}")
        return {}
    res = defaultdict(list)
    for p in paths:
        m = re.search(r"span([\d.]+)d\.csv$", os.path.basename(p))
        if not m:
            warns.append(f"我们系统 A: 文件名里解析不出 span: {os.path.basename(p)}")
            continue
        span = float(m.group(1))
        with open(p, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                bs = fnum(r.get("buffer_size"))
                if bs is not None and int(bs) == int(main_buffer):
                    io, lat = fnum(r.get("q2_io_mb_per_slice")), fnum(r.get("q2_lat_ms"))
                    if io is not None and lat is not None:
                        res[span].append((io, lat, os.path.basename(p)))
    final = {}
    for span, lst in res.items():
        if len(lst) > 1:
            warns.append(f"我们系统 A: span={span_str(span)} 有 {len(lst)} 份汇总文件，已取平均："
                         + ", ".join(x[2] for x in lst))
        final[span] = (mean([x[0] for x in lst]), mean([x[1] for x in lst]))
    return final


def ratio_table_A(neo, ours, out):
    if not neo or not ours:
        return
    spans = sorted({s for (_, s) in neo if s in ours})
    rows = []
    for s in spans:
        io, lat = ours[s]
        noidx = next((v for (g, sp), v in neo.items() if sp == s and is_noidx(g)), None)
        idx = next((v for (g, sp), v in neo.items() if sp == s and not is_noidx(g)), None)
        rows.append([
            span_str(s),
            f"{fmt(io, 3)} / {fmt(lat, 3)}",
            f"{fmt(noidx['read']) if noidx else '-'} / {fmt(noidx['client']) if noidx else '-'}",
            f"{fmt(idx['read']) if idx else '-'} / {fmt(idx['client']) if idx else '-'}",
            fmt_ratio(ratio(idx["read"], io)) if idx else "-",
            fmt_ratio(ratio(idx["client"], lat)) if idx else "-",
            fmt_ratio(ratio(noidx["read"], io)) if noidx else "-",
            fmt_ratio(ratio(noidx["client"], lat)) if noidx else "-",
        ])
    out.append("")
    out.append("### A 对比（读取量 MB / 延迟 ms；比值 = Neo4j ÷ 我们）")
    out.append(md_table(["跨度(天)", "我们", "Neo4j 无索引", "Neo4j 有索引",
                         "有索引/我们 读取", "有索引/我们 延迟",
                         "无索引/我们 读取", "无索引/我们 延迟"], rows))


# ---------------------------------------------------------------- 实验 B
def summarize_neo_B(neo_dir, out, warns):
    paths = sorted(glob.glob(os.path.join(neo_dir, "neo4j_B_*.csv")))
    if not paths:
        warns.append(f"B: 没找到 {neo_dir}/neo4j_B_*.csv")
        return {}
    rows = read_csvs(paths)
    uniq, dup = {}, 0
    for r in rows:
        key = (r.get("group"), r.get("qid"), r.get("repeat_idx"))
        if key in uniq:
            dup += 1
        uniq[key] = r
    if dup:
        warns.append(f"B: {dup} 行重复（同 group/qid/repeat_idx），已保留后出现的")

    byg = defaultdict(list)
    for r in uniq.values():
        byg[r.get("group")].append(r)

    stats, table, term_rows = {}, [], []
    for g, rs in sorted(byg.items(), key=lambda kv: kv[0] or ""):
        qids = sorted({int(r["qid"]) for r in rs})
        missing = sorted(set(range(max(qids) + 1)) - set(qids)) if qids else []
        reps = sorted({r.get("repeat_idx") for r in rs})
        if missing:
            warns.append(f"B: group={g} 缺失 qid 共 {len(missing)} 个，前几个: {missing[:10]}")
        if len(reps) > 1:
            warns.append(f"B: group={g} 出现多个 repeat_idx: {reps}，下面的均值把它们混在一起")
        terms = Counter(r.get("terminate_reason") for r in rs)
        st = dict(
            n=len(rs), client=mean([fnum(r.get("elapsed_ms_client")) for r in rs]),
            server=mean([fnum(r.get("elapsed_ms_server")) for r in rs]),
            read=mean([fnum(r.get("phys_read_mb")) for r in rs]),
            nodes=mean([fnum(r.get("nodes_visited")) for r in rs]),
            hops=mean([fnum(r.get("effective_hops")) for r in rs]),
            terms=terms)
        stats[g] = st
        table.append([g, st["n"], fmt(st["client"]), fmt(st["server"]), fmt(st["read"]),
                      fmt(st["nodes"], 1), fmt(st["hops"], 2)])
        n = st["n"]
        term_rows.append([g] + [f"{k}: {v} ({100.0 * v / n:.1f}%)" for k, v in sorted(terms.items())])
    out.append("")
    out.append("## 实验 B：Neo4j 多跳时态遍历（每条查询均值）")
    out.append(md_table(["group", "条数", "客户端 ms", "服务端 ms", "读取量 MB", "平均访问顶点", "平均有效跳数"], table))
    out.append("")
    for tr in term_rows:
        out.append("终止原因 " + "；".join(str(x) for x in tr))
    return stats


def parse_report(path, hop, seed, warns):
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()

    def section(prefix):
        start = None
        for i, l in enumerate(lines):
            if l.strip().startswith(prefix):
                start = i
                break
        if start is None:
            return []
        end = len(lines)
        for j in range(start + 1, len(lines)):
            s = lines[j].strip()
            if s.startswith("TABLE ") or s.startswith("###") or s.startswith("====="):
                end = j
                break
        return lines[start:end]

    def row_of(sec):
        header, row = None, None
        for l in sec:
            if "|" not in l:
                continue
            parts = l.split("|")
            first = parts[0].strip()
            if first.lower() == "seed":
                header = [c.strip() for c in parts[1:]]
            elif first == str(seed):
                row = [c.strip() for c in parts[1:]]
        return header, row

    h1, r1 = row_of(section(f"TABLE 1.{hop}:"))
    h2, r2 = row_of(section(f"TABLE 2.{hop}:"))
    if not (h1 and r1 and h2 and r2):
        warns.append(f"我们系统 B: 在 {os.path.basename(path)} 里没解析到 TABLE 1.{hop}/2.{hop} 的 Seed {seed} 行")
        return {}
    res = {}
    for name, c1, c2 in zip(h1, r1, r2):
        m = re.match(r"\s*([\d.]+)", c1)
        res[name] = (fnum(c2), float(m.group(1)) if m else None)  # (读取量 MB/query, 延迟 ms)
    return res


def ratio_table_B(neo, ours, out):
    if not neo or not ours:
        return
    for g, st in neo.items():
        rows = []
        for name, (io, lat) in ours.items():
            rows.append([name, fmt(io), fmt(lat), fmt_ratio(ratio(st["read"], io)),
                         fmt_ratio(ratio(st["client"], lat))])
        out.append("")
        out.append(f"### B 对比（Neo4j group={g}：读取 {fmt(st['read'])} MB，延迟 {fmt(st['client'])} ms）")
        out.append(md_table(["我们的重排策略", "读取量 MB/query", "延迟 ms", "Neo4j÷我们 读取", "Neo4j÷我们 延迟"], rows))


# ---------------------------------------------------------------- 实验 C
def apparent_size(path, skip_names=()):
    """尽量模拟 du -sb：目录自身和文件的表观大小之和，可跳过指定文件名。"""
    total = os.lstat(path).st_size
    for root, dirs, files in os.walk(path):
        for d in dirs:
            total += os.lstat(os.path.join(root, d)).st_size
        for f in files:
            if f in skip_names:
                continue
            total += os.lstat(os.path.join(root, f)).st_size
    return total


def summarize_C(neo_dir, our_dir, out, warns):
    path = os.path.join(neo_dir, "neo4j_disk_usage.csv")
    sizes = {}
    if os.path.exists(path):
        rows = read_csvs([path])
        seen, uniq = set(), []
        for r in rows:
            k = tuple((a, b) for a, b in r.items() if a != "_file")
            if k in seen:
                warns.append("C: neo4j_disk_usage.csv 有完全重复的行，已去重")
                continue
            seen.add(k)
            uniq.append(r)
        cols = [c for c in uniq[0].keys() if c != "_file"] if uniq else []
        label_col = next((c for c in cols if c.lower() in ("label", "name", "dir", "group", "db")), cols[0] if cols else None)
        bytes_col = next((c for c in cols if "byte" in c.lower()), None)
        if bytes_col is None:
            for c in reversed(cols):
                if all(fnum(r.get(c)) is not None for r in uniq):
                    bytes_col = c
                    break
        if label_col and bytes_col:
            for r in uniq:
                v = fnum(r.get(bytes_col))
                if v is not None:
                    sizes[r[label_col]] = v
        else:
            warns.append(f"C: 解析不出标签列/字节列，列名为 {cols}")
    else:
        warns.append(f"C: 没找到 {path}")

    if our_dir and os.path.isdir(our_dir):
        measured = apparent_size(our_dir, skip_names=("chunk_structural_hotness.bin",))
        sizes["_ours_measured"] = float(measured)

    if not sizes:
        return
    ours = next((v for k, v in sizes.items() if "etempo" in k.lower()), None)
    ours_m = sizes.get("_ours_measured")
    noidx = next((v for k, v in sizes.items() if "idx" in k.lower() and is_noidx(k)), None)
    idx = next((v for k, v in sizes.items() if "idx" in k.lower() and not is_noidx(k) and not k.startswith("_")), None)

    rows = [[k, f"{v:,.0f}", f"{v / MIB:,.2f}"] for k, v in sizes.items()]
    out.append("")
    out.append("## 实验 C：磁盘占用")
    out.append(md_table(["标签", "字节", "MiB"], rows))
    base = ours_m if ours_m is not None else ours
    if ours is not None and ours_m is not None and abs(ours - ours_m) > 1:
        warns.append(f"C: CSV 里的 etempograph 大小（{ours:,.0f}B）与本机重新量的结果（{ours_m:,.0f}B）不一致"
                     "，请确认 CSV 统计的目录，以及是否扣掉了 chunk_structural_hotness.bin")
    if base:
        out.append("")
        out.append(f"以我们系统 {base / MIB:,.2f} MiB 为基准（{'本机重新量' if ours_m is not None else 'CSV'}）：")
        if noidx:
            out.append(f"- Neo4j 无索引 {fmt_ratio(noidx / base)}")
        if idx:
            out.append(f"- Neo4j 有索引 {fmt_ratio(idx / base)}")
        if noidx and idx:
            out.append(f"- ts 索引增量 {(idx - noidx) / MIB:,.2f} MiB（占无索引 {100.0 * (idx - noidx) / noidx:.1f}%）")


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--name", default="dataset")
    ap.add_argument("--neo-dir", default=None, help="含 neo4j_A_*.csv / neo4j_B_*.csv / neo4j_disk_usage.csv 的目录")
    ap.add_argument("--buffer-dir", default=None, help="results/buffer_sweep")
    ap.add_argument("--buffer-key", default=None, help="汇总文件名里的数据集键，如 youtube / wiki_en")
    ap.add_argument("--main-buffer", type=int, default=None, help="主配置窗口（YouTube 1000000，Wiki 2000000）")
    ap.add_argument("--report", default=None, help="我们系统的 final report 文本")
    ap.add_argument("--hop", type=int, default=4)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--our-storage-dir", default=None, help="可选：我们系统的存储目录，直接量一次大小")
    ap.add_argument("--time-json", default=None, help="可选：time_range_*.json")
    ap.add_argument("--out", default=None, help="汇总 Markdown 写到哪（默认 neo4j_summary_<name>.md）")
    args = ap.parse_args()

    out, warns = [f"# Neo4j 对比汇总：{args.name}", ""], []

    if args.time_json and os.path.exists(args.time_json):
        with open(args.time_json, encoding="utf-8") as f:
            t = json.load(f)
        out.append(f"时间范围 json：min_ts={t.get('min_ts')}，max_ts={t.get('max_ts')}")
        out.append("")

    neo_A = summarize_neo_A(args.neo_dir, out, warns) if args.neo_dir else {}
    ours_A = summarize_ours_A(args.buffer_dir, args.buffer_key, args.main_buffer, warns)
    ratio_table_A(neo_A, ours_A, out)

    neo_B = summarize_neo_B(args.neo_dir, out, warns) if args.neo_dir else {}
    ours_B = parse_report(args.report, args.hop, args.seed, warns) if args.report else {}
    ratio_table_B(neo_B, ours_B, out)

    if args.neo_dir or args.our_storage_dir:
        summarize_C(args.neo_dir or "", args.our_storage_dir, out, warns)

    out.append("")
    out.append("## 核对提示")
    if warns:
        out.extend(f"- {w}" for w in warns)
    else:
        out.append("- 无")

    text = "\n".join(out) + "\n"
    print(text)
    path = args.out or f"neo4j_summary_{args.name}.md"
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    print(f"[已写入 {path}]", file=sys.stderr)


if __name__ == "__main__":
    main()
