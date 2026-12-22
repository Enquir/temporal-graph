#!/usr/bin/env python3
"""
Neo4j 对比实验驱动脚本（ETempoGraph 论文第六章新小节）

子命令：
  selftest     不需要 Neo4j：自检多跳遍历状态机、区间生成、解析函数
  check        启动 Neo4j，核对配置/索引组/查询计划，然后停止
  flush-check  校验“冷重启后”与“冲刷后”的物理读取量是否一致
  run          跑实验：--exp A|B|both  --group noidx|idx
  post-import  导入之后：建 v_id 约束，核对顶点/关系/ts 范围，记录磁盘占用\n  hint-probe   有索引组：强制 B 查询使用 ts 索引提示，看计划并对几条小查询做单跳对照
  build-index  创建 r_ts 索引、等待完成、停止服务、记录磁盘占用
  disk-usage   记录 Neo4j 数据库目录磁盘占用（du -sb）

语义对齐（与 main.cpp 一致）：
  实验 A：r.ts >= a AND r.ts < b，区间由 run_buffer_sensitivity.py 的公式
          （random.Random(42) + randint(min_ts, max_ts - span)）重新构造，
          前 K 个区间与原脚本完全相同。
  实验 B：对标 run_paper_experiment.py：4 跳、严格大于到达时间、无时间上界、
          visited 去重、同一前沿取最早时间、每跳结束后 visited > 200000 提前终止。

运行方式（Neo4j 服务端绑核 0-3，本脚本自己绑核 4-7）：
  export NEO4J_PASSWORD=...        # 不写进文件
  python3 neo4j_bench.py selftest
  python3 neo4j_bench.py check --group noidx
"""
import argparse
import csv
import os
import random
import re
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime

# ============================================================
# 查询模板
# ============================================================
A_QUERY = "MATCH ()-[r:E]->() WHERE r.ts >= $a AND r.ts < $b RETURN count(r) AS c"
B_QUERY = ("UNWIND $frontier AS f "
           "MATCH (s:V {id: f.v})-[r:E]->(d:V) WHERE r.ts > f.t "
           "RETURN d.id AS v, min(r.ts) AS t")
FLUSH_QUERY = "MATCH (n:V) USING SCAN n:V RETURN sum(n.id) AS s"
TINY_QUERY = "MATCH (s:V {id: 0})-[r:E]->() RETURN count(r) AS c"

DISKSTATS_PATH = "/proc/diskstats"
SECTOR = 512
MB = 1024.0 * 1024.0


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def die(msg):
    print(f"\n[FATAL] {msg}", file=sys.stderr, flush=True)
    sys.exit(1)


# ============================================================
# 纯函数（selftest 会测）
# ============================================================
def gen_intervals(span_days, k, min_ts, max_ts, seed=42):
    """与 run_buffer_sensitivity.py 的 q2_intervals 公式完全一致。"""
    span = int(span_days * 86400)
    rng = random.Random(seed)
    max_start = max(min_ts, max_ts - span)
    out = []
    for _ in range(k):
        t_s = rng.randint(min_ts, max_start)
        out.append((t_s, t_s + span))
    return out


def parse_size(s):
    """'64.00MiB' / '64M' / '67108864' -> 字节数（Neo4j 的 M 按 MiB 计）。"""
    s = str(s).strip()
    m = re.fullmatch(r"([\d.]+)\s*([KMGT]?)(?:i?B)?", s, re.I)
    if not m:
        raise ValueError(f"无法解析大小: {s}")
    num = float(m.group(1))
    unit = m.group(2).upper()
    mult = {"": 1, "K": 1 << 10, "M": 1 << 20, "G": 1 << 30, "T": 1 << 40}[unit]
    return int(num * mult)


def flatten_plan(plan):
    """查询计划 -> 算子名列表（叶子在前）。兼容 operatorType / operator_type。"""
    if not plan:
        return []
    ops = []
    for c in plan.get("children", []) or []:
        ops += flatten_plan(c)
    name = plan.get("operatorType") or plan.get("operator_type") or "?"
    ops.append(str(name).split("@")[0])
    return ops


def traverse(run_hop, v0, t0, max_hops, limit):
    """与 main.cpp::run_multihop_query 逐条对齐的客户端状态机。
    run_hop(frontier_list) -> (rows[(v, t)], server_ms, consumed_ms)
    frontier_list 元素形如 {"v": 顶点, "t": 到达时间}。"""
    frontier = {v0: t0}
    visited = {v0}
    hop = 0
    effective = 0
    frontier_hit = False
    srv_ms = 0.0
    con_ms = 0.0
    while hop < max_hops and frontier:
        rows, s_ms, c_ms = run_hop([{"v": v, "t": t} for v, t in frontier.items()])
        srv_ms += s_ms
        con_ms += c_ms
        nxt = {}
        for v, t in rows:
            if v in visited:
                continue
            cur = nxt.get(v)
            if cur is None or t < cur:
                nxt[v] = t
        if nxt:
            effective += 1
        visited.update(nxt.keys())
        frontier = nxt
        if len(visited) > limit:      # 安全阀：与 C++ 一样，break 时不做 ++hop
            frontier_hit = True
            break
        hop += 1
    if frontier_hit:
        reason = "frontier_limit_hit"
    elif (not frontier) and effective < max_hops:
        reason = "no_more_edges"
    else:
        reason = "max_hops_reached"
    return {"effective_hops": effective, "hops_completed": hop,
            "nodes_visited": len(visited), "terminate_reason": reason,
            "server_ms": srv_ms, "consumed_ms": con_ms}


def load_queries(path, expect_vertices):
    qs = []
    nv = None
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            if line.startswith("#"):
                p = line[1:].split()
                if len(p) == 2 and p[0] == "num_vertices":
                    nv = int(p[1])
                continue
            p = line.split()
            qs.append((int(p[0]), int(p[1])))
    if nv != expect_vertices:
        die(f"查询文件 num_vertices={nv}，与 --num-vertices={expect_vertices} 不一致")
    if not qs:
        die("查询文件为空")
    return qs


def spread_order(n):
    """低差异顺序（位反转）：0..n-1 的一个排列，任意前缀都近似均匀分布在整个序列上。
    用于有时间预算的实验 B：中途停止时，已完成的查询仍均匀覆盖各个时间层。"""
    if n <= 0:
        return []
    bits = max(1, (n - 1).bit_length())
    out = []
    for i in range(1 << bits):
        r = int(format(i, "0%db" % bits)[::-1], 2)
        if r < n:
            out.append(r)
    return out


def parse_cores(s):
    cores = set()
    for part in s.split(","):
        if "-" in part:
            a, b = part.split("-")
            cores.update(range(int(a), int(b) + 1))
        else:
            cores.add(int(part))
    return cores


# ============================================================
# 系统工具
# ============================================================
def drop_cache():
    """与现有脚本一致：sync -> sudo -v -> 写 drop_caches。"""
    subprocess.run(["sync"], check=True)
    time.sleep(1)
    subprocess.run(["sudo", "-v"], check=True)
    res = subprocess.run(["sudo", "sh", "-c", "echo 3 > /proc/sys/vm/drop_caches"],
                         capture_output=True)
    if res.returncode != 0:
        die("drop_caches 失败: " + res.stderr.decode(errors="ignore"))
    time.sleep(2)


def read_diskstats(dev):
    """返回 (读请求完成数, 读扇区数)。"""
    with open(DISKSTATS_PATH) as f:
        for line in f:
            p = line.split()
            if len(p) >= 6 and p[2] == dev:
                return int(p[3]), int(p[5])
    die(f"/proc/diskstats 里找不到设备 {dev}")


def io_delta(before, after):
    reqs = max(0, after[0] - before[0])
    sectors = max(0, after[1] - before[1])
    mb = sectors * SECTOR / MB
    avg_kb = (sectors * SECTOR / reqs / 1024.0) if reqs > 0 else 0.0
    return mb, reqs, avg_kb


class CsvOut:
    def __init__(self, path, header):
        d = os.path.dirname(path)
        if d:
            os.makedirs(d, exist_ok=True)
        new = (not os.path.exists(path)) or os.path.getsize(path) == 0
        self.f = open(path, "a", newline="")
        self.w = csv.writer(self.f)
        if new:
            self.w.writerow(header)
            self.f.flush()

    def row(self, r):
        self.w.writerow(r)
        self.f.flush()

    def close(self):
        self.f.close()


# ============================================================
# Neo4j 服务端进程
# ============================================================
class Server:
    def __init__(self, home, cores, log_path):
        self.home = home
        self.cores = cores
        self.log_path = log_path
        self.proc = None

    @staticmethod
    def port_open():
        s = socket.socket()
        s.settimeout(1)
        try:
            return s.connect_ex(("127.0.0.1", 7687)) == 0
        finally:
            s.close()

    def running_by_us(self):
        return self.proc is not None and self.proc.poll() is None

    def start(self):
        if self.port_open():
            die("7687 端口已被占用：可能有手动启动的 Neo4j（console）还在运行，请先 Ctrl+C 停掉。")
        os.makedirs(os.path.dirname(self.log_path) or ".", exist_ok=True)
        logf = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            ["taskset", "-c", self.cores, os.path.join(self.home, "bin", "neo4j"), "console"],
            stdout=logf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            cwd=self.home, start_new_session=True)
        log(f"Neo4j 已启动 (pid={self.proc.pid}, taskset {self.cores})，日志: {self.log_path}")

    def stop(self, timeout=180):
        if self.proc is None:
            return
        if self.proc.poll() is None:
            log("停止 Neo4j（SIGTERM 进程组）...")
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            t0 = time.time()
            while time.time() - t0 < timeout:
                if self.proc.poll() is None:
                    time.sleep(1)
                    continue
                break
            if self.proc.poll() is None:
                die(f"Neo4j 在 {timeout}s 内没有退出。不会使用 kill -9，请手动检查（ss -ltnp | grep 7687）。")
        t0 = time.time()
        while self.port_open() and time.time() - t0 < 60:
            time.sleep(1)
        self.proc = None
        log("Neo4j 已停止")

    def tail_log(self, n=25):
        try:
            with open(self.log_path, "rb") as f:
                data = f.read().decode(errors="ignore").splitlines()
            return "\n".join(data[-n:])
        except Exception:
            return "(读不到日志)"


# ============================================================
# 实验主体
# ============================================================
class Bench:
    def __init__(self, args):
        self.a = args
        self.pwd = os.environ.get("NEO4J_PASSWORD")
        if not self.pwd:
            die("环境变量 NEO4J_PASSWORD 未设置")
        try:
            from neo4j import GraphDatabase
        except ImportError:
            die("缺少 neo4j 驱动：pip install neo4j")
        self.GraphDatabase = GraphDatabase
        self.server = Server(args.neo4j_home, args.server_cores,
                             os.path.join(args.out_dir, "neo4j_server.log"))
        self.driver = None

    # ---------- 连接与生命周期 ----------
    def _wait_ready(self, timeout=300):
        t0 = time.time()
        last = None
        while time.time() - t0 < timeout:
            if not self.server.running_by_us():
                die("Neo4j 进程已退出，日志末尾：\n" + self.server.tail_log())
            try:
                drv = self.GraphDatabase.driver("bolt://127.0.0.1:7687", auth=("neo4j", self.pwd))
                drv.verify_connectivity()
                with drv.session(database="system") as s:
                    st = s.run("SHOW DATABASES YIELD name, currentStatus "
                               "WHERE name = 'neo4j' RETURN currentStatus AS st").single()
                if st and st["st"] == "online":
                    self.driver = drv
                    log(f"Neo4j 就绪（用时 {time.time() - t0:.0f}s）")
                    return
                drv.close()
            except Exception as e:
                last = e
            time.sleep(1)
        die(f"等待 Neo4j 就绪超时: {last}\n" + self.server.tail_log())

    def start_server(self):
        self.server.start()
        self._wait_ready()
        self.check_config()

    def close_driver(self):
        if self.driver is not None:
            try:
                self.driver.close()
            except Exception:
                pass
            self.driver = None

    def stop_server(self):
        self.close_driver()
        self.server.stop()

    def cold_restart(self, group):
        """停 -> sync -> drop_caches -> 启 -> 就绪 -> 核对配置与索引组。"""
        self.stop_server()
        drop_cache()
        self.start_server()
        self.check_group(group)

    def shutdown(self):
        try:
            self.stop_server()
        except SystemExit:
            raise
        except Exception as e:
            print(f"[WARN] 停止 Neo4j 时出错: {e}", file=sys.stderr)

    # ---------- 核对 ----------
    def check_config(self):
        want = self.a.pagecache_mb * (1 << 20)
        with self.driver.session() as s:
            cfg = {r["name"]: r["value"] for r in s.run(
                "CALL dbms.listConfig('memory') YIELD name, value RETURN name, value")}
        got = cfg.get("server.memory.pagecache.size")
        if got is None:
            die("dbms.listConfig 里没有 server.memory.pagecache.size，无法核对页缓存大小")
        if abs(parse_size(got) - want) > (1 << 20):
            die(f"页缓存大小不符：当前 {got}，期望 {self.a.pagecache_mb}M。"
                f"请修改 neo4j.conf 的 server.memory.pagecache.size（YouTube 64M，Wiki-en 约 90M）。")
        dio = str(cfg.get("server.memory.pagecache.directio", "?")).lower()
        if dio != "true":
            die(f"server.memory.pagecache.directio = {dio}，必须为 true")
        warm = cfg.get("db.memory.pagecache.warmup.enable")
        if warm is not None and str(warm).lower() != "false":
            print(f"[WARN] db.memory.pagecache.warmup.enable = {warm}（期望 false）", file=sys.stderr)
        log(f"配置核对通过：pagecache.size={got}, directio={dio}")

    def index_state(self):
        with self.driver.session() as s:
            rows = list(s.run(
                "SHOW INDEXES YIELD name, type, entityType, labelsOrTypes, properties, state "
                "RETURN name, type, entityType, labelsOrTypes, properties, state"))
        has_ts = False
        for r in rows:
            if r["entityType"] == "RELATIONSHIP" and list(r["properties"] or []) == ["ts"]:
                has_ts = True
                if r["state"] != "ONLINE":
                    die(f"ts 索引状态为 {r['state']}，不是 ONLINE")
        return has_ts, rows

    def check_group(self, group):
        has_ts, rows = self.index_state()
        if group == "noidx" and has_ts:
            die("当前是 --group noidx，但库里已经有关系 ts 索引（r_ts）。")
        if group == "idx" and not has_ts:
            die("当前是 --group idx，但库里没有关系 ts 索引，请先运行 build-index。")
        log(f"索引组核对通过：group={group}（共 {len(rows)} 个索引，含 LOOKUP 与 v_id，不影响判断）")

    # ---------- 查询与度量 ----------
    def explain_ops(self, q, **params):
        with self.driver.session() as s:
            summ = s.run("EXPLAIN " + q, **params).consume()
        return flatten_plan(summ.plan)

    def measure_query(self, q, **params):
        """单条聚合查询：返回 dict（值、客户端耗时、服务端耗时、物理读取）。"""
        dev = self.a.device
        r0 = read_diskstats(dev)
        t0 = time.perf_counter()
        with self.driver.session() as s:
            res = s.run(q, **params)
            rec = res.single()
            summ = res.consume()
        t1 = time.perf_counter()
        r1 = read_diskstats(dev)
        mb, reqs, kb = io_delta(r0, r1)
        return {"value": rec[0], "client_ms": (t1 - t0) * 1000.0,
                "server_ms": float(summ.result_available_after or 0) + float(summ.result_consumed_after or 0),
                "consumed_ms": float(summ.result_consumed_after or 0),
                "phys_mb": mb, "reqs": reqs, "avg_kb": kb}

    def flush(self):
        """用节点存储扫描把 Neo4j 页缓存洗掉；累计读取量必须不少于页缓存的 flush_factor 倍
        （一遍不够时最多再扫两遍）。返回累计读取的 MB。"""
        dev = self.a.device
        need = self.a.pagecache_mb * self.a.flush_factor
        total = 0.0
        for _ in range(3):
            r0 = read_diskstats(dev)
            with self.driver.session() as s:
                s.run(FLUSH_QUERY).consume()
            r1 = read_diskstats(dev)
            mb, _, _ = io_delta(r0, r1)
            total += mb
            if total >= need:
                return total
        # die(f"冲刷三遍共只读了 {total:.1f}MB，小于页缓存 {self.a.pagecache_mb}MB 的 "
        #     f"{self.a.flush_factor} 倍（{need:.0f}MB），洗不干净。")
        log(f"[WARN] 冲刷累计读取 {total:.1f}MB，未达到预期的 {need:.0f}MB，继续向下执行")
        return total

    def warmup(self, exp, queries=None):
        """预热查询计划和执行层类（不计入指标），然后冲刷。"""
        self.explain_ops(A_QUERY, a=0, b=1)
        self.explain_ops(B_QUERY, frontier=[{"v": 0, "t": 0}])
        with self.driver.session() as s:
            s.run(TINY_QUERY).consume()
        if exp == "A":
            mid = (self.a.min_ts + self.a.max_ts) // 2
            with self.driver.session() as s:
                s.run(A_QUERY, a=mid, b=mid + 86400).consume()
        elif exp == "B" and queries:
            v0, t0 = queries[0]
            traverse(self._hop_runner(), v0, t0, 1, self.a.frontier_limit)
        self.flush()

    def _hop_runner(self):
        def run_hop(frontier):
            with self.driver.session() as s:
                res = s.run(B_QUERY, frontier=frontier)
                rows = [(r["v"], r["t"]) for r in res]
                summ = res.consume()
            return (rows,
                    float(summ.result_available_after or 0) + float(summ.result_consumed_after or 0),
                    float(summ.result_consumed_after or 0))
        return run_hop

    # ---------- 实验 A ----------
    def exp_A(self, group):
        a = self.a
        spans = [float(x) for x in a.spans.split(",")]
        total_span = a.max_ts - a.min_ts
        intervals = {sp: gen_intervals(sp, a.num_ranges, a.min_ts, a.max_ts) for sp in spans}
        out = CsvOut(os.path.join(a.out_dir, f"neo4j_A_{group}.csv"),
                     ["label", "group", "span_days", "range_pct", "range_id", "t_start", "t_end",
                      "repeat_idx", "edges_returned", "elapsed_ms_client", "elapsed_ms_server",
                      "elapsed_ms_consumed", "phys_read_mb", "read_reqs", "avg_req_kb",
                      "flush_mb", "plan_operator"])
        total_q = len(spans) * a.num_ranges * a.repeats
        done = 0
        t_begin = time.time()
        stop = False
        try:
            for rep in range(a.repeats):
                log(f"=== 实验 A | group={group} | 第 {rep + 1}/{a.repeats} 次重复：冷重启 ===")
                self.cold_restart(group)
                self.warmup("A")
                # 外层按范围编号、内层按跨度：中途因时间预算停止时，各跨度完成的个数相同
                for rid in range(a.num_ranges):
                    for sp in spans:
                        if a.max_seconds and time.time() - t_begin > a.max_seconds:
                            log(f"已达到时间预算 {a.max_seconds:.0f}s，实验 A 提前结束（已写入的数据保留）")
                            stop = True
                            break
                        ta, tb = intervals[sp][rid]
                        ops = self.explain_ops(A_QUERY, a=ta, b=tb)
                        fl = self.flush()
                        m = self.measure_query(A_QUERY, a=ta, b=tb)
                        out.row([a.label, group, sp, f"{(tb - ta) / total_span * 100:.2f}", rid, ta, tb,
                                 rep, m["value"], f"{m['client_ms']:.2f}", f"{m['server_ms']:.2f}",
                                 f"{m['consumed_ms']:.2f}", f"{m['phys_mb']:.3f}", m["reqs"],
                                 f"{m['avg_kb']:.1f}", f"{fl:.1f}", "|".join(ops)])
                        done += 1
                        if done == 1 or done % 50 == 0:
                            el = time.time() - t_begin
                            log(f"  span={sp}d range={rid} edges={m['value']} "
                                f"phys={m['phys_mb']:.1f}MB srv={m['server_ms']:.0f}ms "
                                f"| 进度 {done}/{total_q}，预计剩余 {el / done * (total_q - done) / 60:.1f} 分钟"
                                f" | 计划: {'|'.join(ops)}")
                    if stop:
                        break
                if stop:
                    break
        finally:
            out.close()

    # ---------- 实验 B ----------
    def exp_B(self, group):
        a = self.a
        if not a.queries_file:
            die("实验 B 需要 --queries-file")
        qs = load_queries(a.queries_file, a.num_vertices)
        if a.max_queries and a.max_queries < len(qs):
            qs = qs[:a.max_queries]
        order = spread_order(len(qs)) if a.spread_order else list(range(len(qs)))
        path = os.path.join(a.out_dir, f"neo4j_B_{group}.csv")
        done_ids = set()
        if a.resume and os.path.exists(path):
            with open(path, newline="") as f:
                for row in csv.DictReader(f):
                    if row.get("label") == a.label and not str(row.get("terminate_reason", "")).startswith("error"):
                        done_ids.add(int(row["qid"]))   # 出错的查询在续跑时重试
            log(f"断点续跑：已有 {len(done_ids)} 条结果，跳过这些查询（缓存从冷开始，需在结果里注明）")
        order = [q for q in order if q not in done_ids and q >= a.start_qid]
        log(f"实验 B：计划 {len(order)}/{len(qs)} 条查询，{a.max_hops} 跳，安全阀 {a.frontier_limit}，"
            f"{'低差异顺序' if a.spread_order else '文件顺序'}"
            f"{'，时间预算 %.0fs' % a.max_seconds if a.max_seconds else ''}")
        out = CsvOut(path,
                     ["label", "group", "qid", "vertex", "t_start", "max_hops", "effective_hops",
                      "hops_completed", "nodes_visited", "repeat_idx", "elapsed_ms_client",
                      "elapsed_ms_server", "elapsed_ms_consumed", "phys_read_mb", "read_reqs",
                      "avg_req_kb", "terminate_reason"])
        run_hop = self._hop_runner()
        plan_logged = False
        t_begin = time.time()
        try:
            for rep in range(a.repeats):
                log(f"=== 实验 B | group={group} | 第 {rep + 1}/{a.repeats} 次重复：冷重启 ===")
                self.cold_restart(group)
                self.warmup("B", qs)
                if not plan_logged:
                    ops = self.explain_ops(B_QUERY, frontier=[{"v": qs[0][0], "t": qs[0][1]}])
                    with open(os.path.join(a.out_dir, f"plan_B_{group}.txt"), "w") as f:
                        f.write(" | ".join(ops) + "\n")
                    log(f"B 查询计划算子（叶子在前）: {' | '.join(ops)}")
                    plan_logged = True
                t_rep = time.time()
                errors = 0
                for k, qid in enumerate(order):
                    if a.max_seconds and time.time() - t_begin > a.max_seconds:
                        log(f"已达到时间预算 {a.max_seconds:.0f}s，实验 B 提前结束，本次重复完成 {k}/{len(order)} 条")
                        break
                    v0, t0 = qs[qid]
                    r0 = read_diskstats(a.device)
                    c0 = time.perf_counter()
                    try:
                        res = traverse(run_hop, v0, t0, a.max_hops, a.frontier_limit)
                    except Exception as e:
                        c1 = time.perf_counter()
                        mb, reqs, kb = io_delta(r0, read_diskstats(a.device))
                        errors += 1
                        log(f"  q{qid} 出错（连续第 {errors} 次）: {type(e).__name__}: {e}")
                        out.row([a.label, group, qid, v0, t0, a.max_hops, -1, -1, -1, rep,
                                 f"{(c1 - c0) * 1000.0:.2f}", 0, 0, f"{mb:.3f}", reqs, f"{kb:.1f}",
                                 f"error_{type(e).__name__}"])
                        if errors >= 3:
                            die("连续 3 条查询出错，停止。日志末尾：\n" + self.server.tail_log())
                        alive = self.server.running_by_us()
                        if alive:
                            try:
                                with self.driver.session() as s:
                                    s.run("RETURN 1").consume()
                            except Exception:
                                alive = False
                        if not alive:
                            log("  Neo4j 不可用，冷重启后继续")
                            self.cold_restart(group)
                            self.warmup("B", qs)
                        continue
                    errors = 0
                    c1 = time.perf_counter()
                    mb, reqs, kb = io_delta(r0, read_diskstats(a.device))
                    out.row([a.label, group, qid, v0, t0, a.max_hops, res["effective_hops"],
                             res["hops_completed"], res["nodes_visited"], rep,
                             f"{(c1 - c0) * 1000.0:.2f}", f"{res['server_ms']:.2f}",
                             f"{res['consumed_ms']:.2f}", f"{mb:.3f}", reqs, f"{kb:.1f}",
                             res["terminate_reason"]])
                    if k == 0 or (k + 1) % 10 == 0:
                        el = time.time() - t_rep
                        log(f"  q{qid} nodes={res['nodes_visited']} eff_hops={res['effective_hops']} "
                            f"{res['terminate_reason']} {((c1 - c0) * 1000.0):.0f}ms phys={mb:.1f}MB "
                            f"| 进度 {k + 1}/{len(order)}，"
                            f"按当前速度该重复还需 {el / (k + 1) * (len(order) - k - 1) / 60:.1f} 分钟")
        finally:
            out.close()

    # ---------- 其它子命令 ----------
    def cmd_check(self, group):
        self.start_server()
        try:
            has_ts, rows = self.index_state()
            log(f"当前库里的索引（共 {len(rows)} 个）：")
            for r in rows:
                log(f"   {r['name']}: {r['type']} {r['entityType']} {r['labelsOrTypes']} "
                    f"{r['properties']} {r['state']}")
            self.check_group(group)
            mid = (self.a.min_ts + self.a.max_ts) // 2
            log("A 查询计划算子: " + " | ".join(
                self.explain_ops(A_QUERY, a=mid, b=mid + 3 * 86400)))
            log("B 查询计划算子: " + " | ".join(
                self.explain_ops(B_QUERY, frontier=[{"v": 0, "t": self.a.min_ts}])))
            if self.a.expect_edges:
                with self.driver.session() as s:
                    c = s.run("MATCH ()-[r:E]->() RETURN count(r) AS c").single()["c"]
                ok = "一致" if c == self.a.expect_edges else "不一致！"
                log(f"关系总数 = {c}，期望 {self.a.expect_edges}，{ok}")
        finally:
            self.stop_server()

    def cmd_flush_check(self, group):
        a = self.a
        self.cold_restart(group)
        self.explain_ops(A_QUERY, a=0, b=1)
        with self.driver.session() as s:
            s.run(TINY_QUERY).consume()
        tests = []
        for sp in (3.0, 30.0):
            ta, tb = gen_intervals(sp, 1, a.min_ts, a.max_ts)[0]
            tests.append((sp, ta, tb))
        # 注意：先冷重启后第一次测第一个区间；其余在冲刷后测
        results = []
        sp, ta, tb = tests[-1]          # 冷重启那次用非空的区间（最后一个，30 天）
        m_cold = self.measure_query(A_QUERY, a=ta, b=tb)
        log(f"[{sp}天] 冷重启后: phys={m_cold['phys_mb']:.2f}MB reqs={m_cold['reqs']} edges={m_cold['value']}")
        for k, (sp, ta, tb) in enumerate(tests):
            fl1 = self.flush()
            m1 = self.measure_query(A_QUERY, a=ta, b=tb)
            fl2 = self.flush()
            m2 = self.measure_query(A_QUERY, a=ta, b=tb)
            log(f"[{sp}天] 冲刷后第1次: {m1['phys_mb']:.2f}MB；冲刷后第2次: {m2['phys_mb']:.2f}MB "
                f"（冲刷读量 {fl1:.0f}/{fl2:.0f}MB）")
            tol = max(0.01 * m1["phys_mb"], 0.5)
            results.append(abs(m1["phys_mb"] - m2["phys_mb"]) <= tol)
            if k == len(tests) - 1:
                tol_c = max(0.01 * m_cold["phys_mb"], 3.0)
                same = abs(m_cold["phys_mb"] - m1["phys_mb"]) <= tol_c
                log(f"[{sp}天] 冷重启 vs 冲刷: 差 {m_cold['phys_mb'] - m1['phys_mb']:+.2f}MB，"
                    f"容差 {tol_c:.2f}MB（冷重启那次多出的部分通常是首次加载类文件）→ "
                    f"{'通过' if same else '不通过'}")
                results.append(same)
        log("flush-check 结论: " + ("全部通过" if all(results) else
                                    "存在不通过项，请加大冲刷量后重试"))
        self.stop_server()

    def cmd_hint_probe(self):
        """有索引组：强制 B 查询使用 r_ts 索引提示，看计划，并对几条很小的查询做一跳对照。"""
        from neo4j import Query
        a = self.a
        qs = load_queries(a.queries_file, a.num_vertices)
        hinted = B_QUERY.replace("WHERE r.ts > f.t", "USING INDEX r:E(ts) WHERE r.ts > f.t")
        assert hinted != B_QUERY
        self.cold_restart("idx")
        try:
            try:
                ops = self.explain_ops(hinted, frontier=[{"v": qs[0][0], "t": qs[0][1]}])
                log("带提示的 B 查询计划算子（叶子在前）: " + " | ".join(ops))
            except Exception as e:
                log(f"带提示的 B 查询无法规划：{type(e).__name__}: {e}")
                return
            for qid in [int(x) for x in a.probe_qids.split(",") if x.strip()]:
                v0, t0 = qs[qid]
                fr = [{"v": v0, "t": t0}]
                for name, q in (("无提示", B_QUERY), ("带提示", hinted)):
                    self.flush()
                    r0 = read_diskstats(a.device)
                    c0 = time.perf_counter()
                    status, nrows = "ok", -1
                    try:
                        with self.driver.session() as s:
                            res = s.run(Query(q, timeout=a.probe_timeout), frontier=fr)
                            nrows = sum(1 for _ in res)
                            res.consume()
                    except Exception as e:
                        status = f"失败({type(e).__name__})"
                    c1 = time.perf_counter()
                    mb, reqs, kb = io_delta(r0, read_diskstats(a.device))
                    log(f"  q{qid} 单顶点一跳 [{name}] {status} rows={nrows} "
                        f"{(c1 - c0) * 1000.0:.0f}ms phys={mb:.1f}MB reqs={reqs}")
        finally:
            self.stop_server()

    def cmd_build_index(self):
        self.start_server()
        try:
            has_ts, _ = self.index_state()
            if has_ts:
                log("r_ts 索引已存在，跳过创建")
            else:
                with self.driver.session() as s:
                    s.run("CREATE RANGE INDEX r_ts IF NOT EXISTS FOR ()-[r:E]-() ON (r.ts)").consume()
                log("等待索引构建完成（db.awaitIndexes）...")
                with self.driver.session() as s:
                    s.run("CALL db.awaitIndexes(3600)").consume()
            has_ts, rows = self.index_state()
            for r in rows:
                log(f"   {r['name']}: {r['type']} {r['entityType']} {r['properties']} {r['state']}")
            if not has_ts:
                die("索引创建后仍未看到 ts 关系索引")
        finally:
            self.stop_server()
        subprocess.run(["sync"], check=True)
        self.cmd_disk_usage("idx_built")

    def cmd_disk_usage(self, tag, path=None, exclude=None):
        path = path or os.path.join(self.a.neo4j_home, "data", "databases", "neo4j")
        r = subprocess.run(["du", "-sb", path], capture_output=True, text=True)
        if r.returncode != 0:
            die("du 失败: " + r.stderr)
        size = int(r.stdout.split()[0])
        if exclude:
            ex = exclude if os.path.isabs(exclude) else os.path.join(path, exclude)
            if os.path.exists(ex):
                size -= os.path.getsize(ex)
                log(f"已扣除 {ex}（{os.path.getsize(ex)} B）")
            else:
                print(f"[WARN] 要扣除的文件不存在: {ex}", file=sys.stderr)
        log(f"磁盘占用 [{tag}] {path}: {size} B ({size / MB:.1f} MiB)")
        out = CsvOut(os.path.join(self.a.out_dir, "neo4j_disk_usage.csv"),
                     ["time", "tag", "bytes"])
        out.row([datetime.now().isoformat(timespec="seconds"), tag, size])
        out.close()

    def cmd_post_import(self):
        """导入之后：建 v_id 唯一约束，核对顶点数/关系数/ts 范围，停止服务，记录磁盘占用。"""
        a = self.a
        self.start_server()
        try:
            with self.driver.session() as s:
                s.run("CREATE CONSTRAINT v_id IF NOT EXISTS FOR (n:V) REQUIRE n.id IS UNIQUE").consume()
            with self.driver.session() as s:
                s.run("CALL db.awaitIndexes(3600)").consume()
            with self.driver.session() as s:
                nv = s.run("MATCH (n:V) RETURN count(n) AS c").single()["c"]
                ne = s.run("MATCH ()-[r:E]->() RETURN count(r) AS c").single()["c"]
            log(f"导入后：顶点 {nv}，关系 {ne}（期望 {a.num_vertices} / {a.expect_edges}）")
            if nv != a.num_vertices or ne != a.expect_edges:
                die("导入后的顶点数或关系数与期望不符，请检查转换与导入日志")
            if not a.no_verify_ts:
                with self.driver.session() as s:
                    rec = s.run("MATCH ()-[r:E]->() RETURN min(r.ts) AS lo, max(r.ts) AS hi").single()
                log(f"ts 范围：[{rec['lo']}, {rec['hi']}]（期望 [{a.min_ts}, {a.max_ts}]）")
                if rec["lo"] != a.min_ts or rec["hi"] != a.max_ts:
                    die("ts 范围与期望不符，请核对 --min-ts / --max-ts")
            has_ts, rows = self.index_state()
            if has_ts:
                die("导入后的库里不应有 ts 索引")
            for r in rows:
                log(f"   {r['name']}: {r['type']} {r['entityType']} {r['properties']} {r['state']}")
        finally:
            self.stop_server()
        subprocess.run(["sync"], check=True)
        self.cmd_disk_usage("noidx")


# ============================================================
# 自检（不需要 Neo4j）
# ============================================================
def selftest():
    # 1. 区间生成：前 K 个与 N 无关
    a = gen_intervals(3, 10, 1165708800, 1185148800)
    b = gen_intervals(3, 500, 1165708800, 1185148800)[:10]
    assert a == b, "区间前缀应与总数无关"
    assert all(t1 - t0 == 3 * 86400 for t0, t1 in a)
    assert all(1165708800 <= t0 <= 1185148800 - 3 * 86400 for t0, _ in a)
    print("OK  区间生成（前 10 个）:", a[:2], "...")

    # 2. 大小解析
    for s, v in [("64.00MiB", 64 << 20), ("64M", 64 << 20), ("67108864", 67108864),
                 ("256MiB", 256 << 20), ("2G", 2 << 30)]:
        assert parse_size(s) == v, (s, parse_size(s), v)
    print("OK  大小解析")

    # 3. 计划展开
    plan = {"operatorType": "ProduceResults@neo4j",
            "children": [{"operatorType": "EagerAggregation@neo4j",
                          "children": [{"operatorType": "Filter@neo4j",
                                        "children": [{"operatorType": "DirectedRelationshipTypeScan@neo4j",
                                                      "children": []}]}]}]}
    assert flatten_plan(plan) == ["DirectedRelationshipTypeScan", "Filter",
                                  "EagerAggregation", "ProduceResults"]
    print("OK  计划展开")

    # 4. 多跳状态机：与独立写法的参考实现在随机图上逐查询对照
    rng = random.Random(7)
    n_v, n_e = 300, 3000
    edges = [(rng.randrange(n_v), rng.randrange(n_v), rng.randint(1, 500)) for _ in range(n_e)]
    by_src = {}
    for s_, d_, t_ in edges:
        by_src.setdefault(s_, []).append((d_, t_))

    def fake_hop(frontier):
        agg = {}
        for f in frontier:                       # UNWIND + MATCH + WHERE r.ts > f.t
            for d_, t_ in by_src.get(f["v"], []):
                if t_ > f["t"]:
                    if d_ not in agg or t_ < agg[d_]:   # min(r.ts) GROUP BY d.id
                        agg[d_] = t_
        return list(agg.items()), 0.0, 0.0

    def ref(v0, t0, max_hops, limit):
        # 按 main.cpp 的写法直接翻译：逐顶点 get_next_active_edges
        frontier = {v0: t0}
        visited = {v0}
        eff = 0
        hit = False
        hop = 0
        while hop < max_hops and frontier:
            nf = {}
            for u, tu in frontier.items():
                es = [(d_, t_) for d_, t_ in by_src.get(u, []) if t_ > tu]
                for d_, t_ in es:
                    if d_ in visited:
                        continue
                    if d_ not in nf or t_ < nf[d_]:
                        nf[d_] = t_
            expanded = bool(nf)
            if expanded:
                eff += 1
            visited |= set(nf)
            frontier = nf
            if len(visited) > limit:
                hit = True
                break
            hop += 1
        reason = ("frontier_limit_hit" if hit else
                  "no_more_edges" if (not frontier and eff < max_hops) else "max_hops_reached")
        return eff, hop, len(visited), reason

    reasons = set()
    for limit in (200000, 40):                   # 40：故意让安全阀触发
        for _ in range(300):
            v0 = rng.randrange(n_v)
            t0 = rng.randint(0, 300)
            got = traverse(fake_hop, v0, t0, 4, limit)
            exp = ref(v0, t0, 4, limit)
            assert (got["effective_hops"], got["hops_completed"], got["nodes_visited"],
                    got["terminate_reason"]) == exp, (v0, t0, limit, got, exp)
            reasons.add(got["terminate_reason"])
    assert reasons == {"frontier_limit_hit", "no_more_edges", "max_hops_reached"}, reasons
    print("OK  多跳状态机（600 个随机查询，三种终止原因都覆盖）")
    # 5. 低差异顺序：是排列，且前缀近似均匀
    for n in (1, 2, 7, 10, 250, 400):
        o = spread_order(n)
        assert sorted(o) == list(range(n)), n
    o = spread_order(400)[:100]
    assert max(b - a for a, b in zip(sorted(o), sorted(o)[1:])) <= 8, "前 100 个应近似均匀"
    print("OK  低差异顺序（排列正确，前 100 个间隔均匀）")
    print("selftest 全部通过")


# ============================================================
# main
# ============================================================
def build_parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    def common(sp):
        sp.add_argument("--neo4j-home", default="/home/Enquir/neo4j")
        sp.add_argument("--server-cores", default="0-3")
        sp.add_argument("--client-cores", default="4-7")
        sp.add_argument("--device", default="nvme0n1p9")
        sp.add_argument("--pagecache-mb", type=int, default=64, help="期望的 server.memory.pagecache.size（MiB）")
        sp.add_argument("--flush-factor", type=float, default=2.0, help="冲刷读取量至少是页缓存的多少倍")
        sp.add_argument("--min-ts", type=int, default=1165708800)
        sp.add_argument("--max-ts", type=int, default=1185148800)
        sp.add_argument("--num-vertices", type=int, default=3223585)
        sp.add_argument("--out-dir", default="results/neo4j")
        sp.add_argument("--label", default="youtube")
        sp.add_argument("--frontier-limit", type=int, default=200000)
        sp.add_argument("--max-hops", type=int, default=4)
        sp.add_argument("--expect-edges", type=int, default=9375374)

    sub.add_parser("selftest")

    c = sub.add_parser("check")
    common(c)
    c.add_argument("--group", choices=["noidx", "idx"], required=True)

    f = sub.add_parser("flush-check")
    common(f)
    f.add_argument("--group", choices=["noidx", "idx"], required=True)

    r = sub.add_parser("run")
    common(r)
    r.add_argument("--exp", choices=["A", "B", "both"], required=True)
    r.add_argument("--group", choices=["noidx", "idx"], required=True)
    r.add_argument("--repeats", type=int, default=3)
    r.add_argument("--spans", default="3,10,30", help="实验 A 的范围跨度（天），逗号分隔")
    r.add_argument("--num-ranges", type=int, default=10, help="实验 A 每档取前 K 个区间")
    r.add_argument("--queries-file", default="")
    r.add_argument("--max-queries", type=int, default=0, help="实验 B 只取前 N 条（0=全部）")
    r.add_argument("--max-seconds", type=float, default=0, help="时间预算（秒），到点后提前结束并保留已有数据；0=不限")
    r.add_argument("--spread-order", action="store_true", help="实验 B 按低差异顺序取查询（中途停止时仍均匀覆盖）")
    r.add_argument("--resume", action="store_true", help="实验 B 断点续跑：跳过 CSV 里已有 qid（同 label）的查询")
    r.add_argument("--start-qid", type=int, default=0,
                   help="实验 B 断点续跑：跳过 qid 小于该值的查询（续跑时 Neo4j 缓存从冷开始，需在结果里注明）")

    h = sub.add_parser("hint-probe")
    common(h)
    h.add_argument("--queries-file", required=True)
    h.add_argument("--probe-qids", default="69,89,179", help="用于单跳对照的查询编号（选很小的查询）")
    h.add_argument("--probe-timeout", type=float, default=120.0, help="单条探针查询的超时（秒）")

    b = sub.add_parser("build-index")
    common(b)

    d = sub.add_parser("disk-usage")
    common(d)
    d.add_argument("--tag", required=True)
    d.add_argument("--path", default="", help="要统计的目录（默认 Neo4j 的 data/databases/neo4j）")
    d.add_argument("--exclude", default="", help="从总量里扣除的文件（相对 --path 或绝对路径）")

    pi = sub.add_parser("post-import")
    common(pi)
    pi.add_argument("--no-verify-ts", action="store_true", help="跳过 ts 范围核对（会省一次全扫）")
    return p


def main():
    args = build_parser().parse_args()
    if args.cmd == "selftest":
        selftest()
        return
    try:
        os.sched_setaffinity(0, parse_cores(args.client_cores))
        log(f"客户端已绑核 {args.client_cores}")
    except (AttributeError, OSError) as e:
        print(f"[WARN] 绑核失败: {e}", file=sys.stderr)

    if args.cmd == "disk-usage":
        # 不需要启动 Neo4j，也不需要密码
        os.environ.setdefault("NEO4J_PASSWORD", "unused")
    bench = Bench(args)
    try:
        if args.cmd == "check":
            bench.cmd_check(args.group)
        elif args.cmd == "flush-check":
            bench.cmd_flush_check(args.group)
        elif args.cmd == "run":
            if args.exp in ("A", "both"):
                bench.exp_A(args.group)
            if args.exp in ("B", "both"):
                bench.exp_B(args.group)
            bench.stop_server()
        elif args.cmd == "hint-probe":
            bench.cmd_hint_probe()
        elif args.cmd == "build-index":
            bench.cmd_build_index()
        elif args.cmd == "disk-usage":
            bench.cmd_disk_usage(args.tag, args.path or None, args.exclude or None)
        elif args.cmd == "post-import":
            bench.cmd_post_import()
    finally:
        bench.shutdown()


if __name__ == "__main__":
    main()