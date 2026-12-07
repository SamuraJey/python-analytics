import ast
import keyword

from .dependencies import Manifest

_UNKNOWN = object()
_TRACKED = {
    "importlib",
    "builtins",
    "typing",
    "typing_extensions",
    "setuptools",
    "distutils",
    "distutils.core",
}
_SETUP_REQUIREMENTS = {"install_requires": "runtime", "setup_requires": "build"}


def _identifier(value):
    return value.isidentifier() and not keyword.iskeyword(value)


def _binding(node, aliases):
    if isinstance(node, ast.Name):
        return aliases.get(node.id)
    if isinstance(node, ast.Attribute) and (base := _binding(node.value, aliases)):
        return f"{base}.{node.attr}"
    return None


def _truth(node, aliases, checking):
    if _binding(node, aliases) in {
        "typing.TYPE_CHECKING",
        "typing_extensions.TYPE_CHECKING",
    }:
        return checking
    if isinstance(node, ast.Constant) and isinstance(node.value, bool):
        return node.value
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        truth = _truth(node.operand, aliases, checking)
        return None if truth is None else not truth
    if isinstance(node, ast.BoolOp):
        decisive = isinstance(node.op, ast.Or)
        unknown = False
        for child in node.values:
            result = _truth(child, aliases, checking)
            if result is decisive:
                return decisive
            unknown |= result is None
        return None if unknown else not decisive
    return None


def _literal(node, values, depth=0):
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        return values.get(node.id, _UNKNOWN)
    if depth >= 3:
        return _UNKNOWN
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _literal(node.left, values, depth + 1)
        right = _literal(node.right, values, depth + 1)
        if (
            type(left) is type(right)
            and isinstance(left, (tuple, str))
            and len(left) + len(right) <= 8192
        ):
            return left + right
    if isinstance(node, (ast.List, ast.Tuple)) and len(node.elts) <= 8192:
        return tuple(_literal(child, values, depth + 1) for child in node.elts)
    if isinstance(node, ast.Dict) and len(node.keys) <= 8192:
        result = {}
        for key, value in zip(node.keys, node.values):
            if isinstance(key, ast.Constant) and isinstance(key.value, str):
                result[key.value] = _literal(value, values, depth + 1)
            else:
                result[_UNKNOWN] = _UNKNOWN
        return result
    return _UNKNOWN


def _signed_integer(node):
    sign = 1
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        if isinstance(node.op, ast.USub):
            sign = -1
        node = node.operand
    if isinstance(node, ast.Constant) and type(node.value) is int:
        return sign * node.value
    return None


def _parameters(args):
    for group in (args.posonlyargs, args.args, args.kwonlyargs):
        yield from (arg.arg for arg in group)
    for arg in (args.vararg, args.kwarg):
        if arg is not None:
            yield arg.arg


class _LocalBindings(ast.NodeVisitor):
    """Find names that shadow enclosing bindings throughout a function body."""

    def __init__(self):
        self.names = set()
        self.outer = set()

    def visit_Name(self, node):
        if isinstance(node.ctx, (ast.Store, ast.Del)):
            self.names.add(node.id)

    def visit_Import(self, node):
        self.names.update(
            alias.asname or alias.name.partition(".")[0] for alias in node.names
        )

    visit_ImportFrom = visit_Import

    def visit_Global(self, node):
        self.outer.update(node.names)

    visit_Nonlocal = visit_Global

    def visit_FunctionDef(self, node):
        self.names.add(node.name)

    visit_AsyncFunctionDef = visit_FunctionDef
    visit_ClassDef = visit_FunctionDef

    def visit_Lambda(self, node):
        pass

    def visit_comprehension(self, node):
        # Comprehension iteration targets belong to the comprehension only.
        self.visit(node.iter)
        for condition in node.ifs:
            self.visit(condition)

    def visit_ExceptHandler(self, node):
        if node.name is not None:
            self.names.add(node.name)
        self.generic_visit(node)

    def visit_MatchAs(self, node):
        if node.name is not None:
            self.names.add(node.name)
        self.generic_visit(node)

    visit_MatchStar = visit_MatchAs

    def visit_MatchMapping(self, node):
        if node.rest is not None:
            self.names.add(node.rest)
        self.generic_visit(node)


class Imports(ast.NodeVisitor):
    def __init__(self, collect_setup):
        self.imports = []
        self.manifest = None
        self._seen = set()
        self.aliases = {
            "__import__": "builtins.__import__",
            "TYPE_CHECKING": "typing.TYPE_CHECKING",
        }
        self.values = {}
        self._class_enclosing = None
        self.type_checking = False
        self.collect_setup = collect_setup

    def add(self, path, symbol, kind, relative=False):
        # Static imports already have syntax-checked identifiers from the AST.
        # The source byte limit bounds their length and count.
        module = path.lstrip(".") if relative else path
        if kind == "dynamic" and (
            not module or not all(map(_identifier, module.split(".")))
        ):
            return
        key = path, symbol, kind, relative, self.type_checking
        if key in self._seen:
            return
        self._seen.add(key)
        self.imports.append(
            {
                "root_module": module.partition(".")[0] or None,
                "module_path": path,
                "imported_symbol": symbol,
                "import_kind": kind,
                "is_relative": relative,
                "is_dynamic": kind == "dynamic",
                "is_type_checking": self.type_checking,
            }
        )

    def visit_Import(self, node):
        for alias in node.names:
            self.add(alias.name, None, "import")
            root = alias.name.partition(".")[0]
            bound = alias.name if alias.asname else root
            name = alias.asname or root
            self.values.pop(name, None)
            if bound in _TRACKED:
                self.aliases[name] = bound
            else:
                self.aliases.pop(name, None)

    def visit_ImportFrom(self, node):
        path = "." * node.level + (node.module or "")
        for alias in node.names:
            self.add(path, alias.name, "from", bool(node.level))
            name = alias.asname or alias.name
            self.values.pop(name, None)
            if not node.level and node.module in _TRACKED:
                self.aliases[name] = f"{node.module}.{alias.name}"
            else:
                self.aliases.pop(name, None)

    def visit_Call(self, node):
        function = _binding(node.func, self.aliases)
        if function in {"importlib.import_module", "builtins.__import__"}:
            argument = (
                node.args[0]
                if node.args
                else next((kw.value for kw in node.keywords if kw.arg == "name"), None)
            )
            if isinstance(argument, ast.Constant) and isinstance(argument.value, str):
                path = argument.value
                relative = path.startswith(".")
                if function == "builtins.__import__":
                    level = (
                        node.args[4]
                        if len(node.args) > 4
                        else next(
                            (kw.value for kw in node.keywords if kw.arg == "level"),
                            None,
                        )
                    )
                    if level is not None:
                        level = _signed_integer(level)
                        # Bound synthetic padding, not the source path length.
                        if level is None or not 0 <= level <= 2048:
                            path = ""
                        elif level:
                            path = "." * level + path
                            relative = True
                self.add(path, None, "dynamic", relative)
        elif function in {"setuptools.setup", "distutils.core.setup"}:
            if self.manifest is None:
                self.manifest = Manifest("setup.py")
            for kw in node.keywords:
                if kw.arg in _SETUP_REQUIREMENTS:
                    self.manifest.requirements(
                        _literal(kw.value, self.values),
                        _SETUP_REQUIREMENTS[kw.arg],
                        kw.arg,
                    )
                elif kw.arg == "extras_require":
                    self._extras(_literal(kw.value, self.values))
                elif kw.arg is None:
                    kwargs = _literal(kw.value, self.values)
                    if isinstance(kwargs, dict):
                        for name, kind in _SETUP_REQUIREMENTS.items():
                            if name in kwargs:
                                self.manifest.requirements(kwargs[name], kind, name)
                        if "extras_require" in kwargs:
                            self._extras(kwargs["extras_require"])
                        self.manifest.partial |= _UNKNOWN in kwargs
                    else:
                        self.manifest.partial = True
        if (
            self.values
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.attr
            in {
                "append",
                "extend",
                "insert",
                "remove",
                "pop",
                "clear",
                "update",
                "setdefault",
                "popitem",
                "reverse",
                "sort",
            }
        ):
            self._invalidate_value(node.func.value.id)
        self.generic_visit(node)

    def _extras(self, value):
        if not isinstance(value, dict):
            self.manifest.partial = True
            return
        for requirements in value.values():
            self.manifest.requirements(requirements, "optional", "extras_require")

    def _invalidate_value(self, name):
        previous = self.values.get(name, _UNKNOWN)
        if previous is not _UNKNOWN:
            self.values = {
                name: item for name, item in self.values.items() if item is not previous
            }

    def _assign(self, targets, value):
        if value is not None:
            self.visit(value)
        literal = _literal(value, self.values) if self.collect_setup else _UNKNOWN
        binding = _binding(value, self.aliases)
        for target in targets:
            for child in ast.walk(target):
                if isinstance(child, ast.Name):
                    if isinstance(child.ctx, (ast.Store, ast.Del)):
                        self.aliases.pop(child.id, None)
                        self.values.pop(child.id, None)
                    elif isinstance(target, (ast.Attribute, ast.Subscript)):
                        self._invalidate_value(child.id)
            if isinstance(target, ast.Name):
                if literal is not _UNKNOWN:
                    self.values[target.id] = literal
                if binding is not None:
                    self.aliases[target.id] = binding
            else:
                self.visit(target)

    def visit_Assign(self, node):
        self._assign(node.targets, node.value)

    def visit_NamedExpr(self, node):
        self._assign((node.target,), node.value)

    def visit_AnnAssign(self, node):
        self.visit(node.annotation)
        if node.value is not None:
            self._assign((node.target,), node.value)

    def visit_AugAssign(self, node):
        self.visit(node.value)
        self._assign((node.target,), None)

    def visit_Delete(self, node):
        self._assign(node.targets, None)

    def visit_Name(self, node):
        if isinstance(node.ctx, (ast.Store, ast.Del)):
            self.aliases.pop(node.id, None)
            self.values.pop(node.id, None)

    def visit_For(self, node):
        self.visit(node.iter)
        self.visit(node.target)
        for child in node.body:
            self.visit(child)
        for child in node.orelse:
            self.visit(child)

    visit_AsyncFor = visit_For

    def visit_ExceptHandler(self, node):
        if node.type is not None:
            self.visit(node.type)
        if node.name is not None:
            self.aliases.pop(node.name, None)
            self.values.pop(node.name, None)
        for child in node.body:
            self.visit(child)
        if node.name is not None:
            self.aliases.pop(node.name, None)
            self.values.pop(node.name, None)

    def _visit_comprehension(self, node):
        first = node.generators[0]
        self.visit(first.iter)

        def visit(child):
            if isinstance(child, ast.comprehension):
                if child is not first:
                    self.visit(child.iter)
                self.visit(child.target)
                for condition in child.ifs:
                    self.visit(condition)
            else:
                self.visit(child)

        outputs = (
            (node.key, node.value) if isinstance(node, ast.DictComp) else (node.elt,)
        )
        self.scoped((*node.generators, *outputs), (), visit, lexical=True)

    visit_ListComp = _visit_comprehension
    visit_SetComp = _visit_comprehension
    visit_DictComp = _visit_comprehension
    visit_GeneratorExp = _visit_comprehension

    def visit_If(self, node):
        self.visit(node.test)
        self.branches(node.test, node.body, node.orelse, self.visit)

    def branches(self, test, body, alternative, visit):
        flag = self.type_checking
        off = _truth(test, self.aliases, False)
        on = _truth(test, self.aliases, True)
        aliases, values = self.aliases, self.values
        branch_aliases, branch_values = [], []
        for nodes, only_checking in (
            (body, off is False and on is not False),
            (alternative, off is True and on is not True),
        ):
            self.type_checking = flag or only_checking
            self.aliases, self.values = aliases.copy(), values.copy()
            for child in nodes:
                visit(child)
            branch_aliases.append(self.aliases)
            branch_values.append(self.values)
        self.type_checking = flag
        first, second = branch_aliases
        self.aliases = {
            name: alias for name, alias in first.items() if second.get(name) == alias
        }
        first, second = branch_values
        self.values = {
            name: item for name, item in first.items() if second.get(name) is item
        }

    def visit_FunctionDef(self, node):
        self._visit_definition_header(node)
        self.aliases.pop(node.name, None)
        self.values.pop(node.name, None)
        self._visit_function_body(node.body, node.args)

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_Lambda(self, node):
        self.visit(node.args)
        self._visit_function_body((node.body,), node.args)

    def _visit_function_body(self, body, args):
        bindings = _LocalBindings()
        for child in body:
            bindings.visit(child)
        bindings.names.difference_update(bindings.outer)
        bindings.names.update(_parameters(args))
        self.scoped(body, bindings.names, self.visit, lexical=True)

    def visit_ClassDef(self, node):
        self._visit_definition_header(node)
        self.scoped(node.body, (), self.visit, class_body=True)
        self.aliases.pop(node.name, None)
        self.values.pop(node.name, None)

    def _visit_definition_header(self, node):
        self._visit_field(node.decorator_list)
        for field, value in ast.iter_fields(node):
            if field not in {"body", "decorator_list"}:
                self._visit_field(value)

    def _visit_field(self, value):
        if isinstance(value, ast.AST):
            self.visit(value)
        elif isinstance(value, list):
            for child in value:
                if isinstance(child, ast.AST):
                    self.visit(child)

    def scoped(self, nodes, names, visit, *, lexical=False, class_body=False):
        current = self.aliases, self.values
        class_enclosing = self._class_enclosing
        # Class attributes are visible during class execution, but a nested
        # function, class body, or comprehension cannot close over them.
        enclosing = (
            class_enclosing
            if class_enclosing is not None and (lexical or class_body)
            else current
        )
        self._class_enclosing = enclosing if class_body else None
        self.aliases, self.values = (bindings.copy() for bindings in enclosing)
        try:
            for name in names:
                self.aliases.pop(name, None)
                self.values.pop(name, None)
            for child in nodes:
                visit(child)
        finally:
            self.aliases, self.values = current
            self._class_enclosing = class_enclosing

    def result(self):
        return self.imports, [
            self.manifest.result()
        ] if self.manifest is not None else []
