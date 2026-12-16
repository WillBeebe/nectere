"""Offline pilot gate. Pass plain Python source to verify() or on stdin."""

import ast
import resource
import subprocess
import sys


LIMIT = 4096
BUILTINS = {"sorted": sorted, "min": min, "max": max, "len": len}
NODES = (ast.Assign, ast.For, ast.If, ast.Continue, ast.Return, ast.Name,
         ast.Load, ast.Store, ast.Subscript, ast.Tuple, ast.List, ast.Constant,
         ast.ListComp, ast.GeneratorExp, ast.comprehension, ast.BoolOp, ast.And,
         ast.Or, ast.UnaryOp, ast.Not, ast.USub, ast.Compare, ast.Gt, ast.GtE,
         ast.Lt, ast.LtE, ast.Eq, ast.NotEq, ast.IfExp)


def _allowed(node, loop=False):
    # Only statement calls may mutate lists. No general attribute access.
    if isinstance(node, ast.Expr):
        call = node.value
        return (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
                and isinstance(call.func.value, ast.Name) and _allowed(call.func.value)
                and not call.keywords
                and ((call.func.attr == "append" and len(call.args) == 1)
                     or (call.func.attr == "sort" and not loop and not call.args))
                and all(_allowed(a, loop) for a in call.args))
    if isinstance(node, ast.Call):
        return (isinstance(node.func, ast.Name) and node.func.id in BUILTINS
                and not node.keywords and not (loop and node.func.id == "sorted")
                and len(node.args) == (2 if node.func.id in ("min", "max") else 1)
                and all(_allowed(a, loop) for a in node.args))
    if isinstance(node, ast.Name):
        return not node.id.startswith("_") and node.id not in BUILTINS
    if isinstance(node, ast.Constant):
        return type(node.value) is int
    if isinstance(node, ast.For):
        # The iterable expression is evaluated once, outside the loop.
        return (not loop and _allowed(node.iter) and _allowed(node.target, True)
                and all(_allowed(s, True) for s in node.body + node.orelse))
    if isinstance(node, (ast.ListComp, ast.GeneratorExp)):
        if len(node.generators) != 1 or node.generators[0].is_async:
            return False
        if loop:
            return False
        loop = True
    return isinstance(node, NODES) and all(_allowed(n, loop) for n in ast.iter_child_nodes(node))


def _cases():
    yield [], []
    yield [(1, 2)], [(1, 2)]
    yield [(3, 0), (4, 4)], []
    yield [(3, 7), (3, 10), (7, 8), (11, 12), (9, 9)], [(3, 10), (11, 12)]
    yield [(9, 11), (1, 4), (4, 6), (2, 3), (5, 9), (9, 11)], [(1, 11)]
    yield [(7, 9), (-2, 3), (3, 2), (-8, -4), (7, 8)], [(-8, -4), (-2, 3), (7, 9)]
    yield [(0, 2**80), (-2**90, 1)], [(-2**90, 2**80)]
    yield [(i, i + 1) for i in reversed(range(2048))], [(0, 2048)]
    yield [(i, i + 1) for i in range(4094, -1, -2)], [(i, i + 1) for i in range(0, 4096, 2)]


def _check(source):
    tree = ast.parse(source)
    if len(tree.body) != 1 or not isinstance(tree.body[0], ast.FunctionDef):
        return "expected a single function"
    fn = tree.body[0]
    if (fn.name != "merge_spans" or ast.unparse(fn.args) != "spans" or fn.returns
            or fn.decorator_list or getattr(fn, "type_params", None)
            or not all(_allowed(stmt) for stmt in fn.body)):
        return "outside pilot syntax"

    # Bound even a loop that appends to its own iterable.
    budget = 300_000

    def trace(frame, event, arg):
        nonlocal budget
        budget -= 1
        if budget < 0:
            raise TimeoutError
        return trace

    namespace = {"__builtins__": BUILTINS}
    exec(compile(tree, "<candidate>", "exec"), namespace)
    sys.settrace(trace)
    for pairs, expected in _cases():
        rows = [list(p) for p in pairs]
        for spans in (rows, iter(pairs), tuple(pairs)):
            result = namespace["merge_spans"](spans)
            if rows != [list(p) for p in pairs] or result is spans:
                return "input mutated or reused"
            if (type(result) is not list or result != expected
                    or any(type(v) is not int for pair in result for v in pair)):
                return "incorrect output"
    return "ok"


def verify(source: str) -> tuple[bool, str]:
    if not isinstance(source, str) or len(source) > LIMIT:
        return False, "invalid source size"
    try:
        run = subprocess.run([sys.executable, "-I", "-S", "-B", __file__, "--check"],
                             input=source.encode(), stdout=subprocess.PIPE,
                             stderr=subprocess.DEVNULL, timeout=4, env={})
    except (OSError, UnicodeError, subprocess.TimeoutExpired):
        return False, "verifier unavailable or timed out"
    reason = run.stdout.decode("ascii").strip() if run.returncode == 0 else "worker failed"
    return reason == "ok", reason


if __name__ == "__main__":
    if sys.argv[1:] == ["--check"] and sys.flags.isolated:
        resource.setrlimit(resource.RLIMIT_CPU, (2, 2))
        if sys.platform == "linux":
            resource.setrlimit(resource.RLIMIT_AS, (256 << 20, 256 << 20))
        try:
            print(_check(sys.stdin.read(LIMIT + 1)))
        except Exception as exc:
            print(type(exc).__name__)
    else:
        passed, message = verify(sys.stdin.read(LIMIT + 1))
        print(message)
        sys.exit(0 if passed else 1)
