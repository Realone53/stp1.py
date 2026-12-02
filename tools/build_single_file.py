#!/usr/bin/env python3
"""Bundle the ``qse`` package + ``main.py`` into one self-contained file (``stp1.py``).

The package stays the source of truth; run this after every change:

    python tools/build_single_file.py            # writes ./stp1.py
    python tools/build_single_file.py --check    # fails if stp1.py is out of date

How it works:
* modules are ordered topologically by their module-level ``qse`` imports;
* every ``import qse...`` / ``from qse... import`` (also inside functions) is removed, because all
  names live in one namespace (a removed import inside a block becomes ``pass``);
* module-level third-party / stdlib imports are hoisted to the top (deduplicated);
* top-level name collisions between modules are an error unless the definitions are identical
  (identical duplicates, e.g. ``log = logging.getLogger(__name__)``, are emitted once).
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PKG = ROOT / "qse"
OUT = ROOT / "stp1.py"

HEADER = '''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""stp1.py — QSE: Binance USDT-M Futures 5m Quant Signal Engine (single-file build).

GENERATED FILE — do not edit by hand. Source of truth: the ``qse/`` package.
Rebuild with:  python tools/build_single_file.py
Source digest: {digest}

Usage:
  python stp1.py                       (interactive menu: Telegram setup, live engine, scan, backtest)
  python stp1.py live      [--config config/config.yaml]
  python stp1.py backtest  --start 2026-10-01 --end 2026-11-25 [--symbols BTCUSDT,ETHUSDT] [--out reports/run1]
  python stp1.py report    --records reports/run1/records.jsonl.gz --start ... --end ... --out reports/run1b
  python stp1.py model     list | rollback | activate <version> | prior
  python stp1.py scan

Requirements: Python 3.11+ and numpy. Optional: websockets, PyYAML, certifi, orjson.\nRuns on Android (Pydroid 3): press Run without arguments to get the interactive menu.\nThe validated calibration model is embedded (used when no models/registry.json exists).
The engine only produces signals; it never sends orders to the exchange.
"""
'''


def module_name(path: Path) -> str:
    rel = path.relative_to(ROOT).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def is_internal(node: ast.AST) -> bool:
    if isinstance(node, ast.ImportFrom):
        return (node.module or "").split(".")[0] == "qse" and node.level == 0
    if isinstance(node, ast.Import):
        return any(a.name.split(".")[0] == "qse" for a in node.names)
    return False


def internal_deps(tree: ast.Module) -> set[str]:
    deps: set[str] = set()
    for node in tree.body:  # module level only: function-level imports run later
        if isinstance(node, ast.ImportFrom) and is_internal(node):
            deps.add(node.module or "")
            for a in node.names:  # "from qse.notify import formatter" style
                deps.add(f"{node.module}.{a.name}")
        elif isinstance(node, ast.Import) and is_internal(node):
            deps.update(a.name for a in node.names)
    return deps


def toposort(mods: dict[str, ast.Module]) -> list[str]:
    order: list[str] = []
    state: dict[str, int] = {}

    def visit(m: str, stack: list[str]) -> None:
        if state.get(m) == 2:
            return
        if state.get(m) == 1:
            raise SystemExit("import cycle: " + " -> ".join(stack + [m]))
        state[m] = 1
        for d in sorted(internal_deps(mods[m])):
            if d in mods and d != m:
                visit(d, stack + [m])
        state[m] = 2
        order.append(m)

    for m in sorted(mods):
        visit(m, [])
    return order


def top_level_names(node: ast.stmt) -> list[str]:
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return [node.name]
    if isinstance(node, ast.Assign):
        return [t.id for t in node.targets if isinstance(t, ast.Name)]
    if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
        return [node.target.id]
    return []


def transform(name: str, src: str, hoisted: list[str], seen_defs: dict[str, tuple[str, str]]) -> str:
    tree = ast.parse(src)
    lines = src.splitlines(keepends=True)
    drop: dict[int, str | None] = {}  # line index -> replacement (None = delete)

    def mark(node: ast.stmt, replacement: str | None) -> None:
        for i in range(node.lineno - 1, node.end_lineno):
            drop[i] = None
        if replacement is not None:
            drop[node.lineno - 1] = replacement

    body = tree.body
    # module docstring -> comment banner
    if body and isinstance(body[0], ast.Expr) and isinstance(getattr(body[0], "value", None), ast.Constant) \
            and isinstance(body[0].value.value, str):
        mark(body[0], None)
    for node in body:
        if isinstance(node, ast.ImportFrom) and node.module == "__future__":
            mark(node, None)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            if not is_internal(node):
                hoisted.append(node)
                mark(node, None)
            else:
                # aliased internal names ("from qse.models import SignalState as S") become assignments
                aliases = [f"{a.asname} = {a.name}" for a in getattr(node, "names", []) if a.asname and isinstance(node, ast.ImportFrom)]
                mark(node, ("\n".join(aliases) + "\n") if aliases else None)
        names = top_level_names(node)
        if names:
            seg = ast.get_source_segment(src, node)
            for n in names:
                prev = seen_defs.get(n)
                if prev is None:
                    seen_defs[n] = (name, seg)
                elif prev[1] == seg:
                    mark(node, None)  # identical duplicate
                else:
                    raise SystemExit(f"name collision: {n!r} defined differently in {prev[0]} and {name}")
    # internal imports nested in functions / classes / blocks
    for node in ast.walk(tree):
        if node in body:
            continue
        if isinstance(node, (ast.Import, ast.ImportFrom)) and is_internal(node):
            indent = " " * node.col_offset
            mark(node, f"{indent}pass  # (bundled) {ast.get_source_segment(src, node).splitlines()[0].strip()}\n")
    out = []
    for i, ln in enumerate(lines):
        if i in drop:
            if drop[i] is not None:
                out.append(drop[i])
            continue
        out.append(ln)
    text = "".join(out).strip("\n")
    doc = ast.get_docstring(tree)
    banner = f"# {'=' * 98}\n# {name}\n"
    if doc:
        first = doc.strip().splitlines()[0]
        banner += f"# {first}\n"
    banner += f"# {'=' * 98}\n"
    return banner + "\n" + text + "\n" if text else ""


def merge_imports(nodes: list[ast.stmt]) -> tuple[list[str], list[str]]:
    """Merge hoisted imports: one ``from X import ...`` line per module, unique ``import X [as Y]`` lines."""
    froms: dict[str, set[str]] = {}
    plain: set[str] = set()
    for n in nodes:
        if isinstance(n, ast.ImportFrom):
            names = froms.setdefault(n.module or "", set())
            for a in n.names:
                names.add(f"{a.name} as {a.asname}" if a.asname else a.name)
        else:
            for a in n.names:
                plain.add(f"import {a.name} as {a.asname}" if a.asname else f"import {a.name}")
    # typing.Callable/Awaitable duplicate collections.abc ones: keep the collections.abc versions
    if "collections.abc" in froms and "typing" in froms:
        froms["typing"] -= froms["collections.abc"]
    lines = [f"from {m} import {', '.join(sorted(ns))}" for m, ns in froms.items() if ns] + sorted(plain)

    def root(line: str) -> str:
        return line.split()[1].split(".")[0]

    std = sorted(l for l in lines if root(l) in sys.stdlib_module_names)
    third = sorted(l for l in lines if root(l) not in sys.stdlib_module_names)
    return std, third


DEP_CHECK = '''import importlib.util as _ilu
import sys as _sys

if _sys.version_info < (3, 11):
    _sys.stderr.write("Python 3.11 or newer is required\\n")
    raise SystemExit(1)
if _ilu.find_spec("numpy") is None:
    _sys.stderr.write("The only required package is missing: numpy\\nInstall with:\\n    " + _sys.executable
                      + " -m pip install numpy\\n(Pydroid 3: menu -> Pip -> numpy)\\n"
                      "Optional: websockets (faster WebSocket), PyYAML (YAML config), certifi (TLS certificates), orjson\\n")
    raise SystemExit(1)
'''


def active_model_json() -> str | None:
    """JSON of the active validated model in models/ (embedded into the single file)."""
    import json

    reg = ROOT / "models" / "registry.json"
    if not reg.is_file():
        return None
    active = json.loads(reg.read_text(encoding="utf-8")).get("active")
    if not active:
        return None
    path = ROOT / "models" / f"calibration-{active}.json"
    return json.dumps(json.loads(path.read_text(encoding="utf-8")), separators=(",", ":"))


def build() -> str:
    paths = sorted(PKG.rglob("*.py"))
    srcs = {module_name(p): p.read_text(encoding="utf-8") for p in paths}
    srcs["main"] = (ROOT / "main.py").read_text(encoding="utf-8")
    trees = {m: ast.parse(s) for m, s in srcs.items()}
    order = toposort(trees)
    order.remove("main")
    order.append("main")
    digest = hashlib.sha256(("".join(srcs[m] for m in sorted(srcs)) + (active_model_json() or "")).encode()).hexdigest()[:16]
    hoisted: list[ast.stmt] = []
    seen: dict[str, tuple[str, str]] = {}
    bodies = [transform(m, srcs[m], hoisted, seen) for m in order]
    stdlib, third = merge_imports(hoisted)
    head = (HEADER.format(digest=digest) + "\nfrom __future__ import annotations\n\n" + DEP_CHECK + "\n" + "\n".join(stdlib)
            + "\n\n" + "\n".join(third) + "\n\n")
    body = "\n\n".join(b for b in bodies if b)
    model_json = active_model_json()
    marker = "EMBEDDED_MODEL_JSON: str | None = None"
    if model_json is not None:
        if body.count(marker) != 1:
            raise SystemExit("embedded model marker not found")
        body = body.replace(marker, f"EMBEDDED_MODEL_JSON: str | None = {model_json!r}")
    return head + body.rstrip() + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="exit 1 if the bundled file is stale")
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args()
    text = build()
    out = Path(args.out)
    if args.check:
        ok = out.is_file() and out.read_text(encoding="utf-8") == text
        print("up to date" if ok else f"{out} is stale: run python tools/build_single_file.py")
        return 0 if ok else 1
    out.write_text(text, encoding="utf-8")
    out.chmod(0o755)
    compile(text, str(out), "exec")
    print(f"wrote {out} ({text.count(chr(10))} lines)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
