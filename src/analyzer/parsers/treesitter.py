import ast
import textwrap
import threading

import tree_sitter_python
from tree_sitter import Language, Parser

_LANGUAGE = Language(tree_sitter_python.language())
_THREAD = threading.local()
_FRAGMENTS = {
    "import_statement",
    "import_from_statement",
    "future_import_statement",
    "expression_statement",
    "assignment",
    "augmented_assignment",
    "delete_statement",
    "call",
}
_SCOPES = {"class_definition", "function_definition", "lambda"}


def _parse(fragment, mode="exec"):
    try:
        return ast.parse(fragment, mode=mode)
    except SyntaxError, ValueError, UnicodeError, RecursionError:
        return None


def recover(source, visitor):
    try:
        data = source.encode("utf-8")
    except UnicodeError:
        return False
    parser = getattr(_THREAD, "parser", None)
    if parser is None:
        parser = _THREAD.parser = Parser(_LANGUAGE)
    root = parser.parse(data).root_node
    recovered = not root.has_error

    def fragment(node):
        return data[node.start_byte : node.end_byte].decode("utf-8")

    def branches(node, alternatives):
        condition = node.child_by_field_name("condition")
        consequence = node.child_by_field_name("consequence")
        if condition is None or consequence is None:
            for child in node.named_children:
                walk(child)
            return
        expression = (
            None if condition.has_error else _parse(fragment(condition), "eval")
        )
        if expression is not None:
            visitor.visit(expression.body)
        visitor.branches(
            expression.body if expression is not None else None,
            (consequence,),
            (alternatives,) if alternatives else (),
            lambda child: (
                next_branch(child) if isinstance(child, tuple) else walk(child)
            ),
        )

    def next_branch(alternatives):
        node, *remaining = alternatives
        if node.type == "elif_clause":
            branches(node, tuple(remaining))
        else:
            walk(node)

    def recover_keyword(token):
        # Error recovery may consume a fresh import keyword inside a broken
        # previous statement and leave its module name outside the ERROR node.
        offset = token.start_byte
        start = data.rfind(b"\n", 0, offset) + 1
        if data[start:offset].strip(b" \t\f"):
            return False
        end = data.find(b"\n", offset)
        statement = _parse(data[offset : len(data) if end < 0 else end].decode())
        if statement is None:
            return False
        imports = [
            part
            for part in statement.body
            if isinstance(part, ast.Import | ast.ImportFrom)
        ]
        for part in imports:
            visitor.visit(part)
        return bool(imports)

    def walk(node):
        nonlocal recovered
        kind = node.type
        if kind == "if_statement":
            branches(
                node,
                tuple(
                    child
                    for child in node.named_children
                    if child.type in {"elif_clause", "else_clause"}
                ),
            )
            return
        if node.is_error:
            for child in node.children:
                if child.type in {"import", "from"}:
                    recovered |= recover_keyword(child)
        if kind in _FRAGMENTS and not node.has_error:
            parsed = _parse(fragment(node))
            if parsed is not None:
                recovered = True
                visitor.visit(parsed)
                return
        if kind in _SCOPES:
            # Salvage full scopes where possible, even if another part of the
            # file broke the module parser.
            if not node.has_error and kind != "lambda":
                text = fragment(node)
                indent = " " * node.start_point.column
                parsed = _parse(textwrap.dedent(indent + text))
                if parsed is not None:
                    recovered = True
                    visitor.visit(parsed)
                    return
            body = node.child_by_field_name("body")
            if body is None:
                visitor.scoped(node.named_children, (), walk)
                return
            for child in node.named_children:
                if child != body:
                    walk(child)
            visitor.scoped(
                (body,), (), walk, lexical=True, class_body=kind == "class_definition"
            )
            return
        for child in node.named_children:
            walk(child)

    walk(root)
    return recovered
