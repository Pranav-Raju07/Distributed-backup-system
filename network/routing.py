"""Fixed diamond wiring and pure, deterministic shortest-path selection."""

from collections import defaultdict, deque

# Each link is (switch, port, switch, port). Port numbers must match topology.py.
LINKS = ((1, 2, 2, 1), (1, 3, 3, 1), (2, 2, 4, 1), (3, 2, 4, 2))
# host: (MAC, IP, switch, switch port)
HOSTS = {
    "h1": ("00:00:00:00:00:01", "10.0.0.1", 1, 1),
    "h2": ("00:00:00:00:00:02", "10.0.0.2", 4, 3),
    "h3": ("00:00:00:00:00:03", "10.0.0.3", 4, 4),
}


def graph_for(connected, down_ports):
    graph = defaultdict(dict)
    for left, left_port, right, right_port in LINKS:
        if (left in connected and right in connected
                and (left, left_port) not in down_ports
                and (right, right_port) not in down_ports):
            graph[left][right] = left_port
            graph[right][left] = right_port
    return graph


def shortest_path(graph, source, destination):
    queue = deque([[source]])
    seen = {source}
    while queue:
        path = queue.popleft()
        current = path[-1]
        if current == destination:
            return path
        for neighbor in sorted(graph.get(current, {})):
            if neighbor not in seen:
                seen.add(neighbor)
                queue.append(path + [neighbor])
    return None


def forwarding_table(connected, down_ports):
    """Return destination-MAC output ports; None means explicitly drop."""
    graph = graph_for(connected, down_ports)
    result = {}
    for switch in connected:
        for mac, _, host_switch, host_port in HOSTS.values():
            port = None
            if host_switch in connected and (host_switch, host_port) not in down_ports:
                path = shortest_path(graph, switch, host_switch)
                if path:
                    port = host_port if len(path) == 1 else graph[switch][path[1]]
            result[switch, mac] = port
    return result
