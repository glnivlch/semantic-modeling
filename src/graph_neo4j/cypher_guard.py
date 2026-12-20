"""Структурная проверка пользовательского Cypher без доступа к Neo4j."""

from functools import cache
from pathlib import Path
from unicodedata import category

from lark import Lark, Token, Tree, UnexpectedInput, UnexpectedToken

from .errors import InvalidReadPlan
from .read_validation import ReadPlan, validate_read_plan


MAX_PATH_LENGTH = 8
FUNCTIONS = frozenset({
    "coalesce", "count", "collect", "min", "max", "sum", "avg", "size", "head", "last",
    "tolower", "trim", "tostring", "tointeger", "date", "localdatetime", "duration",
    "labels", "type", "properties", "nodes", "relationships", "length",
})
AGGREGATES = frozenset({"count", "collect", "min", "max", "sum", "avg"})
SCALAR_TYPES = frozenset({
    "any", "bool", "boolean", "date", "duration", "edge", "float", "int", "integer", "map", "node",
    "nothing", "path", "paths", "point", "relationship", "signed", "string", "time", "timestamp", "varchar", "vertex",
})
# Используется только для диагностики уже отклонённого разбора.
UNSUPPORTED_CLAUSES = frozenset({
    "alter", "call", "constraint", "create", "cypher", "delete", "deny", "detach", "drop",
    "explain", "finish", "foreach", "grant", "insert", "load", "merge", "profile", "remove",
    "rename", "revoke", "set", "show", "start", "stop", "terminate", "union", "use", "yield",
})
LENGTH_RULES = frozenset({"exact_length", "bounded_length", "open_length"})


@cache
def _parser() -> Lark:
    grammar = Path(__file__).with_name("cypher_read.lark").read_text(encoding="utf-8")
    return Lark(grammar, parser="lalr", lexer="basic", maybe_placeholders=False)


def validate_read_query(plan: object) -> ReadPlan:
    """Вернуть проверенную копию исходного запроса и его параметров."""
    checked = validate_read_plan(plan)
    cypher = checked["cypher"]
    # Neo4j допускает Unicode-экранирование в исходном тексте. Для одного
    # толкования разделителей разрешаем непосредственный Unicode в данных.
    if "\\u" in cypher or "\\U" in cypher or "\r" in cypher.replace("\r\n", "") or any(
        category(char) in {"Cc", "Cf", "Zl", "Zp"} and char not in "\t\r\n" for char in cypher
    ):
        raise InvalidReadPlan("read_not_allowed", "Используйте обычные символы Unicode без управляющих символов и Unicode-экранирования.")
    try:
        tree = _parser().parse(cypher)
    except UnexpectedInput as error:
        if isinstance(error, UnexpectedToken) and error.token.type != "$END" and (
            error.token.lower() in UNSUPPORTED_CLAUSES or error.expected == {"$END"}
        ):
            raise InvalidReadPlan("read_not_allowed", "Конструкция не входит в разрешённое подмножество Cypher.") from None
        raise InvalidReadPlan(
            "read_syntax", f"Некорректный Cypher (строка {error.line}, столбец {error.column}).",
        ) from None

    _check_tree(tree, checked)
    return checked


def _check_tree(tree: Tree, plan: ReadPlan) -> None:
    lengths: dict[int, tuple[int, bool]] = {}
    for branch in tree.iter_subtrees():
        if branch.data == "parameter":
            if _parameter_name(branch) not in plan["params"]:
                token = branch.children[0]
                raise InvalidReadPlan(
                    "read_invalid_params", f"Отсутствует параметр (строка {token.line}, столбец {token.column}).",
                )
        elif branch.data in {"scalar_type", "temporal_type"}:
            token = branch.children[0]
            types = SCALAR_TYPES if branch.data == "scalar_type" else {"time", "datetime"}
            if token.lower() not in types:
                raise InvalidReadPlan(
                    "read_not_allowed", f"Неподдерживаемый тип (строка {token.line}, столбец {token.column}).",
                )
        elif branch.data == "postfix":
            _check_call(branch)
        elif branch.data in {"limit_clause", "skip_clause"}:
            value = branch.children[0]
            if isinstance(value, Tree) and value.data == "parameter":
                limit = plan["params"][_parameter_name(value)]
                if type(limit) is not int or limit < 0:
                    raise InvalidReadPlan("read_invalid_params", "SKIP и LIMIT ожидают неотрицательный целый параметр.")
        elif branch.data == "edge":
            lengths[id(branch)] = _edge_length(branch)
        elif branch.data == "quantified_group":
            path, quantifier = branch.children
            lengths[id(branch)] = (lengths[id(path)][0] * _upper_bound(quantifier), True)
        elif branch.data == "path":
            lengths[id(branch)] = _path_length(branch, lengths)


def _parameter_name(branch: Tree) -> str:
    name = branch.children[0][1:]
    return name[1:-1].replace("``", "`") if name.startswith("`") else name


def _check_call(branch: Tree) -> None:
    for position, trailer in enumerate(branch.children[1:], 1):
        if not isinstance(trailer, Tree) or trailer.data != "function_arguments":
            continue
        target = branch.children[0]
        if position != 1 or not isinstance(target, Tree) or target.data != "named_expression":
            raise InvalidReadPlan("read_not_allowed", "Разрешены только вызовы встроенных функций без пространства имён.")
        name = target.children[0]
        if name.type != "NAME" or name.lower() not in FUNCTIONS:
            raise InvalidReadPlan("read_not_allowed", "Функция не входит в разрешённый перечень.")
        arguments = trailer.children
        if arguments and isinstance(arguments[0], Tree) and arguments[0].data == "star_arg" and name.lower() != "count":
            raise InvalidReadPlan("read_syntax", "Аргумент * поддерживается только в count(*).")
        if arguments and isinstance(arguments[0], Token) and arguments[0].type == "DISTINCT" and name.lower() not in AGGREGATES:
            raise InvalidReadPlan("read_not_allowed", "DISTINCT внутри вызова разрешён только в агрегатах.")


def _upper_bound(branch: Tree) -> int:
    if branch.data == "open_length":
        raise InvalidReadPlan("read_not_allowed", "Укажите верхнюю границу длины пути.")
    bounds = [str(value).lstrip("0") or "0" for value in branch.children]
    upper = bounds[-1]
    if len(upper) > 1 or int(upper) > MAX_PATH_LENGTH:
        raise InvalidReadPlan("read_limit_exceeded", "Длина переменного пути превышает 8 связей.")
    if len(bounds) == 2 and (len(bounds[0]) > 1 or int(bounds[0]) > int(upper)):
        raise InvalidReadPlan("read_semantics", "Нижняя граница пути больше верхней.")
    return int(upper)


def _edge_length(edge: Tree) -> tuple[int, bool]:
    bounds = [
        bound
        for part in edge.children
        for bound in (part.children if part.data == "detail" else [part])
        if isinstance(bound, Tree) and bound.data in LENGTH_RULES
    ]
    if len(bounds) > 1:
        raise InvalidReadPlan("read_not_allowed", "У связи допустим один квантификатор длины.")
    return (_upper_bound(bounds[0]), True) if bounds else (1, False)


def _path_length(path: Tree, lengths: dict[int, tuple[int, bool]]) -> tuple[int, bool]:
    total = 0
    variable = False
    previous_node = False
    for part in path.children:
        if part.data == "node" and previous_node:
            raise InvalidReadPlan("read_syntax", "Между узлами должна быть связь.")
        previous_node = part.data in {"node", "path_step"}
        if part.data == "path_step":
            part = part.children[0]
        if part.data in {"edge", "quantified_group"}:
            size, quantified = lengths[id(part)]
            total += size
            variable |= quantified
    if variable and total > MAX_PATH_LENGTH:
        raise InvalidReadPlan("read_limit_exceeded", "Длина переменного пути превышает 8 связей.")
    return total, variable
