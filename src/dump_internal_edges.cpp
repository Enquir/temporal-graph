// dump_internal_edges.cpp
//
// TemporalGraph::load_from_file 内部会把原始文件里的 src/dst 按照
// "在时间排序后的边流里第一次出现的顺序"重新映射成 0..num_vertices-1
// 的连续整数（见 temporal_graph.cpp 里的 id_map/next_id 逻辑）。
// StorageEngine 实际做物理布局用的就是这个内部ID，不是原始文件里的
// src/dst数值。
//
// 之前 locality_check.py 一直是直接测原始文件的 src/dst 列，测的是
// "原始ID"的局部性——这跟 StorageEngine 实际使用的"内部ID"是两件
// 不同的事。这也是为什么 shuffle_node_ids.py 打乱原始src/dst之后，
// 内部ID的分配顺序完全不受影响：next_id 只取决于"这个节点第一次在
// 时间排序后的边流里出现的相对位置"，跟它原始数值是什么、被改名成
// 什么完全无关，任何对原始编号的重新贴标签都不会改变"第一次出现的
// 相对顺序"。
//
// 这个工具把 TemporalGraph 加载后【内部ID】的边集合原样导出成
// src\tdst\ttimestamp 格式，可以直接喂给现有的 locality_check.py，
// 从而测的是内部ID的局部性，而不是原始文件的局部性。
//
// 用法: ./dump_internal_edges <输入文件> <输出文件>
// 编译（和 temporal_graph.cpp 放在一起编译）:
//   g++ -O2 -std=c++17 -I.. dump_internal_edges.cpp graph/temporal_graph.cpp -o dump_internal_edges
//   （-I.. 假设本文件和 graph/ 同级，视你实际的include路径调整）

#include "graph/temporal_graph.h"
#include <cstdio>
#include <iostream>

int dp_main(int argc, char** argv) {
    if (argc < 3) {
        std::cerr << "用法: " << argv[0] << " <输入文件> <输出文件>\n";
        return 1;
    }

    TemporalGraph graph;
    graph.load_from_file(argv[1]);

    // get_all_edges() 返回的就是内部ID、且已按时间戳排序的边集合
    const auto& edges = graph.get_all_edges();

    FILE* fout = fopen(argv[2], "w");
    if (!fout) {
        std::cerr << "无法写入文件: " << argv[2] << "\n";
        return 1;
    }
    fprintf(fout, "# Internal-ID dump (assigned by first-appearance order), for locality check\n");
    fprintf(fout, "# Total Edges: %zu, Total Vertices: %d\n",
            edges.size(), graph.num_vertices());
    for (const auto& e : edges) {
        fprintf(fout, "%d\t%d\t%lld\n", e.src, e.dst, e.timestamp);
    }
    fclose(fout);

    std::cout << "写入完成: " << argv[2]
              << "  (edges=" << edges.size()
              << ", vertices=" << graph.num_vertices() << ")\n";
    return 0;
}
