import matplotlib.pyplot as plt
import networkx as nx
from matplotlib.lines import Line2D

FIGURE_SIZE_H, NODE_STEP_H, FIGURE_SIZE_W, NODE_STEP_W = 10, 5, 10, 17


def build_lineage_layout(nodes_distances, task_nodes, path_nodes, x_step=7.0, y_step=2.2, lane_gap=0.9):
    """Deterministic layout optimized for lineage readability."""
    pos = {}
    task_set = set(task_nodes)
    path_set = set(path_nodes)
    all_distances = sorted(set(nodes_distances.values()))

    for dist in all_distances:
        layer_nodes = [node for node, d in nodes_distances.items() if d == dist]
        layer_tasks = sorted([n for n in layer_nodes if n in task_set])
        layer_paths = sorted([n for n in layer_nodes if n in path_set])

        layer_size = max(len(layer_tasks), len(layer_paths), 1)
        if layer_size == 1:
            base_ys = [0.0]
        else:
            center = (layer_size - 1) / 2.0
            base_ys = [(center - i) * y_step for i in range(layer_size)]

        for i, node in enumerate(layer_tasks):
            pos[node] = (dist * x_step, base_ys[i] + lane_gap)
        for i, node in enumerate(layer_paths):
            pos[node] = (dist * x_step, base_ys[i] - lane_gap)

    return pos


def build_edge_styles(graph, pos):
    """Create per-edge drawing styles to reduce overlap in dense lineage graphs."""
    edges = list(graph.edges())
    if not edges:
        return {}

    grouped_by_layer = {}
    for src, dst in edges:
        x_src, _ = pos[src]
        x_dst, _ = pos[dst]
        direction = 1 if x_dst >= x_src else -1
        layer_key = (x_src, x_dst, direction)
        grouped_by_layer.setdefault(layer_key, []).append((src, dst))

    grouped_by_dst = {}
    grouped_by_src = {}
    for src, dst in edges:
        grouped_by_dst.setdefault(dst, []).append((src, dst))
        grouped_by_src.setdefault(src, []).append((src, dst))

    styles = {}
    for edge_group in grouped_by_layer.values():
        edge_group = sorted(edge_group, key=lambda e: (pos[e[0]][1], pos[e[1]][1], e[0], e[1]))
        for i, edge in enumerate(edge_group):
            src, dst = edge
            y_src = pos[src][1]
            y_dst = pos[dst][1]
            dy = y_dst - y_src

            fan_in_group = sorted(grouped_by_dst[dst], key=lambda e: (pos[e[0]][1], e[0]))
            fan_out_group = sorted(grouped_by_src[src], key=lambda e: (pos[e[1]][1], e[1]))
            fan_in_n = len(fan_in_group)
            fan_out_n = len(fan_out_group)
            fan_in_center = (fan_in_n - 1) / 2.0
            fan_out_center = (fan_out_n - 1) / 2.0
            fan_in_idx = fan_in_group.index(edge)
            fan_out_idx = fan_out_group.index(edge)

            fan_in_spread = (fan_in_idx - fan_in_center) / max(1.0, fan_in_center if fan_in_center > 0 else 1.0)
            fan_out_spread = (fan_out_idx - fan_out_center) / max(1.0, fan_out_center if fan_out_center > 0 else 1.0)

            base_spread = 0.75 * fan_in_spread + 0.45 * fan_out_spread
            base_rad = max(-0.58, min(0.58, 0.16 * base_spread + 0.012 * dy))
            is_dense = fan_in_n >= 4 or fan_out_n >= 4
            styles[edge] = {
                'rad': base_rad,
                'width': 0.9 if is_dense else 1.05,
                'alpha': 0.34 if is_dense else 0.5,
            }
    return styles


def format_node_label(node, is_dag_task_fn, label_mode='short'):
    if label_mode == 'full':
        return node
    if is_dag_task_fn(node):
        dag_id, task_id = node.split(': ', 1)
        return f"{task_id}\n({dag_id})"
    parts = [p for p in node.split('/') if p]
    if len(parts) >= 2:
        return f".../{parts[-2]}/{parts[-1]}"
    return node


def build_figure(figsize, width, height):
    if figsize is not None:
        plt.figure(figsize=figsize)
        return
    fig_w = max(16, min(44, FIGURE_SIZE_W + max(1, width) * (NODE_STEP_W * 0.8)))
    fig_h = max(8, min(28, FIGURE_SIZE_H + max(1, height) * (NODE_STEP_H * 0.8)))
    plt.figure(figsize=(fig_w, fig_h))


def classify_edge(src, dst, is_dag_task_fn, full_graph=None):
    """Classify edge semantic to keep colors/styles consistent."""
    src_is_task = is_dag_task_fn(src)
    dst_is_task = is_dag_task_fn(dst)
    if src_is_task and not dst_is_task:
        return 'output'
    if (not src_is_task) and dst_is_task:
        return 'input'
    if src_is_task and dst_is_task:
        return 'task_flow'

    # path -> path on subgraph may collapse path -> task -> path (view_mode path/dag)
    if full_graph is not None and (not src_is_task) and (not dst_is_task):
        for mid in full_graph.successors(src):
            if is_dag_task_fn(mid) and full_graph.has_edge(mid, dst):
                return 'output'

    return 'other'


def get_edge_draw_style(edge_type):
    style_map = {
        'input': {'color': '#2563EB', 'line_style': 'solid', 'alpha': 0.32, 'width_boost': 0.18},
        'output': {'color': '#EA580C', 'line_style': 'solid', 'alpha': 0.30, 'width_boost': 0.15},
        'task_flow': {'color': '#7C3AED', 'line_style': 'dashdot', 'alpha': 0.28, 'width_boost': 0.10},
        'other': {'color': '#94A3B8', 'line_style': 'dotted', 'alpha': 0.20, 'width_boost': 0.0},
    }
    return style_map.get(edge_type, style_map['other'])


def add_graph_legend(view_mode='all'):
    legend_handles = [
        Line2D([0], [0], marker='h', color='w', label='Task node', markerfacecolor='#22C55E',
               markeredgecolor='#14532D', markersize=10),
        Line2D([0], [0], marker='o', color='w', label='Path node', markerfacecolor='#FDE047',
               markeredgecolor='#854D0E', markersize=10),
        Line2D([0], [0], marker='o', color='w', label='Selected node (query)', markerfacecolor='#FCA5A5',
               markeredgecolor='#991B1B', markersize=11),
        Line2D([0], [0], color='#2563EB', lw=2.6, label='Input edge (path → task)'),
        Line2D([0], [0], color='#EA580C', lw=2.6, label='Output edge (task → path)'),
        Line2D([0], [0], color='#7C3AED', lw=2.4, linestyle='dashdot', label='Task flow (task → task)'),
    ]
    if view_mode != 'all':
        legend_handles.append(
            Line2D([0], [0], color='#94A3B8', lw=2.2, linestyle='dotted',
                   label='Collapsed/other edge'),
        )
    plt.legend(
        handles=legend_handles,
        loc='upper left',
        frameon=True,
        framealpha=0.92,
        facecolor='white',
        edgecolor='#D1D5DB',
        fontsize=9,
    )


def draw_lineage_graph(
    graph,
    specific_node,
    selected_distances,
    selected_task_nodes,
    selected_path_nodes,
    labels_map,
    is_dag_task_fn,
    label_mode='short',
    figsize=None,
    width=0,
    height=0,
    full_graph=None,
    view_mode='all',
):
    build_figure(figsize, width, height)

    pos = build_lineage_layout(
        selected_distances,
        selected_task_nodes,
        selected_path_nodes,
        x_step=7.2,
        y_step=3.1,
        lane_gap=1.2,
    )

    edge_styles = build_edge_styles(graph, pos)
    for src, dst in graph.edges():
        style = edge_styles.get((src, dst), {'rad': 0.0, 'width': 0.9, 'alpha': 0.35})
        edge_type = classify_edge(src, dst, is_dag_task_fn, full_graph=full_graph)
        draw_style = get_edge_draw_style(edge_type)
        nx.draw_networkx_edges(
            graph,
            pos,
            edgelist=[(src, dst)],
            width=style['width'] + draw_style['width_boost'],
            alpha=min(0.65, style['alpha'] + draw_style['alpha']),
            edge_color=draw_style['color'],
            style=draw_style['line_style'],
            arrows=True,
            arrowsize=18,
            min_source_margin=8,
            min_target_margin=14,
            arrowstyle='-|>',
            connectionstyle=f"arc3,rad={style['rad']}",
        )

    nx.draw_networkx_nodes(
        graph,
        pos,
        nodelist=selected_task_nodes,
        edgecolors='#14532D',
        node_color='#22C55E',
        node_shape='h',
        node_size=620,
        linewidths=1.4,
    )
    nx.draw_networkx_nodes(
        graph,
        pos,
        nodelist=selected_path_nodes,
        edgecolors='#854D0E',
        node_color='#FDE047',
        node_shape='o',
        node_size=620,
        linewidths=1.4,
    )
    nx.draw_networkx_nodes(
        graph,
        pos,
        nodelist=[specific_node],
        edgecolors='#991B1B',
        node_color='#FCA5A5',
        node_shape='o' if not is_dag_task_fn(specific_node) else 'h',
        node_size=860,
        linewidths=2.2,
    )

    for node, (x, y) in pos.items():
        fontweight = 'demibold' if node == specific_node else 'normal'
        fontcolor = '#EF6262' if node == specific_node else '#03012D'
        label = format_node_label(labels_map[node], is_dag_task_fn=is_dag_task_fn, label_mode=label_mode)
        is_task = is_dag_task_fn(node)
        y_text = y + 0.45 if is_task else y - 0.45
        v_align = 'bottom' if is_task else 'top'
        plt.text(
            x,
            y_text,
            label,
            fontsize=10,
            fontweight=fontweight,
            color=fontcolor,
            zorder=6,
            rotation=0,
            linespacing=1.15,
            ha='center',
            va=v_align,
            bbox=dict(boxstyle='round,pad=0.2', fc='white', ec='none', alpha=0.76),
        )

    add_graph_legend(view_mode=view_mode)
    plt.gca().margins(0.08, 0.08)
    plt.axis('off')
    plt.tight_layout()
    plt.show()
