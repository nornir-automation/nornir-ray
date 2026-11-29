"""Private Nornir code stays in the adapter module and is listed (constitution II, FR-024).

Every module of `src/nornir_ray/` except `_nornir_adapter.py` must not import a private
Nornir name nor access a `._name` attribute of an object it does not own. Each private name
that the adapter uses must appear in `dev/knowledge/nornir-private-api.md`.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "src" / "nornir_ray"
ADAPTER = PACKAGE / "_nornir_adapter.py"
PRIVATE_API_DOC = ROOT / "dev" / "knowledge" / "nornir-private-api.md"

#: Names an object may use for its own private members.
OWN_NAMES = frozenset({"self", "cls"})
ATTRIBUTE_FUNCTIONS = frozenset({"getattr", "setattr", "hasattr", "delattr"})


def _is_private(name: str) -> bool:
    return name.startswith("_") and not (name.startswith("__") and name.endswith("__"))


def _private_uses(source: str) -> list[tuple[int, str]]:
    """Return `(line, private name)` for each private Nornir import and foreign `._name` access."""
    uses: list[tuple[int, str]] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom) and node.module and node.module.split(".")[0] == "nornir":
            uses.extend((node.lineno, part) for part in node.module.split(".") if _is_private(part))
            uses.extend((node.lineno, alias.name) for alias in node.names if _is_private(alias.name))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.split(".")[0] == "nornir":
                    uses.extend((node.lineno, part) for part in alias.name.split(".") if _is_private(part))
        elif isinstance(node, ast.Attribute) and _is_private(node.attr):
            if not (isinstance(node.value, ast.Name) and node.value.id in OWN_NAMES):
                uses.append((node.lineno, node.attr))
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in ATTRIBUTE_FUNCTIONS
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and isinstance(node.args[1].value, str)
            and _is_private(node.args[1].value)
        ):
            uses.append((node.lineno, node.args[1].value))
    return uses


def _modules_outside_the_adapter() -> list[Path]:
    return sorted(path for path in PACKAGE.rglob("*.py") if path != ADAPTER)


@pytest.mark.parametrize("module", _modules_outside_the_adapter(), ids=lambda path: path.name)
def test_module_outside_the_adapter_uses_no_private_nornir_code(module: Path) -> None:
    uses = _private_uses(module.read_text())
    assert uses == [], f"{module.relative_to(ROOT)} uses private code outside _nornir_adapter.py: {uses}"


def test_adapter_exists() -> None:
    assert ADAPTER.is_file()


def test_each_private_name_of_the_adapter_is_listed() -> None:
    document = PRIVATE_API_DOC.read_text()
    names = sorted({name for _, name in _private_uses(ADAPTER.read_text())})
    missing = [name for name in names if f"`{name}`" not in document and f".{name}`" not in document]
    assert missing == [], f"private names used in _nornir_adapter.py but not listed in {PRIVATE_API_DOC.name}"


# The scanner itself


@pytest.mark.parametrize(
    "source",
    [
        "from nornir.core.operations import _OperationTask",
        "from nornir.core._private import thing",
        "import nornir.core._private",
        "host._opening = {}",
        "value = task.host._async_connections",
        "import nornir.core.operations as ops\nops._OperationTask",
        "getattr(host, '_opening')",
        "setattr(host, '_capability_connections', {})",
    ],
)
def test_scanner_finds_private_uses(source: str) -> None:
    assert _private_uses(source) != []


@pytest.mark.parametrize(
    "source",
    [
        "from nornir.core.inventory import Host",
        "self._arguments()",
        "cls._cache",
        "value.__class__",
        "from ._local import thing",
        "getattr(host, 'name')",
    ],
)
def test_scanner_accepts_public_uses(source: str) -> None:
    assert _private_uses(source) == []
