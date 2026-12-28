"""DAG dependency parser for Alibaba Cluster Trace 2018 task_name conventions."""

import re
from typing import Dict, List, Set, Tuple

_DAG_PATTERN = re.compile(r"^[MRJ]\d+(?:_(\d+(?:_\d+)*))?$")


def parse_dag_task_name(task_name: str) -> Tuple[List[str], bool, str]:
    """
    Parses Alibaba 2018 task_name into (parent_ids, is_independent_task, parse_status).
    Examples:
      - 'M1' -> ([], True, 'root')
      - 'R2_1' -> (['1'], False, 'parsed')
      - 'J4_2_3' -> (['2', '3'], False, 'parsed')
      - 'task_LTg0...' -> ([], True, 'opaque_name')
    """
    if not task_name or not isinstance(task_name, str):
        return [], True, "invalid_empty"

    name = task_name.strip()
    m = _DAG_PATTERN.match(name)
    if not m:
        return [], True, "opaque_name"

    deps_group = m.group(1)
    if not deps_group:
        return [], True, "root"

    parents = [p for p in deps_group.split("_") if p]
    return parents, False, "parsed"


def detect_cycles(adj: Dict[str, List[str]]) -> Set[str]:
    """Returns the set of node IDs involved in any directed cycle."""
    state: Dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=visited
    cyclic: Set[str] = set()

    def dfs(node: str, path: List[str]) -> None:
        state[node] = 1
        path.append(node)
        for nxt in adj.get(node, []):
            st = state.get(nxt, 0)
            if st == 1:
                if nxt in path:
                    idx = path.index(nxt)
                    cyclic.update(path[idx:])
            elif st == 0 and nxt in adj:
                dfs(nxt, path)
        path.pop()
        state[node] = 2

    for n in list(adj.keys()):
        if state.get(n, 0) == 0:
            dfs(n, [])
    return cyclic
