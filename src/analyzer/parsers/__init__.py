import ast
import warnings

from .manifests import parse_ini, parse_toml
from .python import Imports
from .treesitter import recover


def parse_source(
    language: str, source: str
) -> tuple[str, str | None, list[dict], list[dict]]:
    """Parse without executing source; only normalized structured results escape."""
    if language == "TOML":
        status, manifests = parse_toml(source)
        return status, "tomllib", [], manifests
    if language == "INI":
        status, manifests = parse_ini(source)
        return status, "configparser", [], manifests
    if language != "Python":
        raise ValueError("unsupported source language")

    # Parsed source can trigger warnings (e.g. for invalid string escapes).
    # Do not emit diagnostics containing text from the source.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", SyntaxWarning)
        warnings.simplefilter("ignore", DeprecationWarning)
        try:
            tree = ast.parse(source)
        except SyntaxError, ValueError, UnicodeError, RecursionError:
            visitor = Imports("setup" in source)
            try:
                recovered = recover(source, visitor)
            except RecursionError:
                recovered = False
            if visitor.manifest is not None:
                visitor.manifest.partial = True
            imports, manifests = visitor.result()
            status = "partial" if recovered or imports or manifests else "error"
            return status, "tree-sitter", imports, manifests

    visitor = Imports("setup" in source)
    try:
        visitor.visit(tree)
    except RecursionError:
        if visitor.manifest is not None:
            visitor.manifest.partial = True
        imports, manifests = visitor.result()
        status = "partial" if imports or manifests else "error"
        return status, "ast", imports, manifests
    imports, manifests = visitor.result()
    return "success", "ast", imports, manifests
