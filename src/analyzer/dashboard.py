import argparse
import csv
import json
from io import StringIO
from pathlib import Path
from typing import NamedTuple

import duckdb
import streamlit as st

from analyzer.analytics.generation import diagnostic_directory, report_directory
from analyzer.analytics.queries import (
    CORE_REPORTS,
    PYTHON_FILE_COVERAGE,
    PYTHON_FILE_RANKINGS,
)


class Ranking(NamedTuple):
    report: str
    label: str
    filter_column: str | None = None


RANKINGS = {
    "Необработанные имена импортов": Ranking(
        "top_modules", "root_module", "is_relative"
    ),
    "Стандартная библиотека": Ranking("top_stdlib", "root_module"),
    "Сторонние: эвристическое сопоставление": Ranking(
        "top_third_party_heuristic", "package"
    ),
    "Сторонние: структурно найденная декларация": Ranking(
        "top_third_party_declared", "package"
    ),
    "Сторонние: декларация подтверждена путём": Ranking(
        "top_third_party_confirmed", "package"
    ),
    "Подмодули": Ranking("top_submodules", "module_path", "is_relative"),
    "Импортируемые символы": Ranking(
        "module_symbols", "module_path || ' : ' || imported_symbol", "is_relative"
    ),
    "Объявленные зависимости": Ranking(
        "top_declared",
        "package || ' · ' || dependency_type || CASE WHEN is_direct IS TRUE THEN ' (прямая)' WHEN is_direct IS FALSE THEN ' (непрямая)' ELSE '' END",
        "dependency_type",
    ),
}

STATUSES = {
    "ambiguous": "Неоднозначное сопоставление",
    "direct_manifest_unobserved": "Прямой манифест не наблюдался",
    "direct_not_observed_structural": "Не найдена в структурно распознанном манифесте",
    "direct_not_observed": "Прямая декларация не найдена",
    "error": "Ошибка разбора",
    "import_ambiguous": "Импорт сопоставлен неоднозначно",
    "import_not_observed": "Импорт не найден",
    "mapping_unknown": "Соответствие пакета не известно",
    "matched_direct": "Совпадает с декларацией из структуры файла",
    "matched_path_confirmed": "Декларация в подтверждённом по пути манифесте",
    "matched_import": "Импорт найден",
    "partial": "Частичный разбор",
    "python_partial_only": "Только частичный Python-разбор",
    "python_unobserved": "Нет пригодного Python-разбора",
    "resolved_only": "Только в lock-файле",
    "success": "Полный разбор",
    "timeout": "Превышено время разбора",
    "too_large": "Файл превышает лимит размера",
    "unknown": "Неизвестный модуль",
    "worker_error": "Сбой процесса разбора файла",
}


@st.cache_data(show_spinner=False, max_entries=96)
def query(source: tuple[Path, int, int], sql: str, arguments: tuple) -> list[dict]:
    with duckdb.connect(config={"threads": "2", "memory_limit": "256MB"}) as connection:
        result = connection.execute(
            f"WITH report AS (SELECT * FROM read_parquet(?)) {sql}",
            [str(source[0]), *arguments],
        )
        columns = tuple(column[0] for column in result.description)
        return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]


def rows(directory: Path, name: str, sql: str, *arguments: object) -> list[dict]:
    path = directory / f"{name}.parquet"
    stat = path.stat()
    return query((path, stat.st_mtime_ns, stat.st_size), sql, arguments)


def display_number(value: int | None) -> str:
    return "—" if value is None else f"{value:,}".replace(",", "\u202f")


def data_table(records: list[dict], filename: str) -> None:
    st.dataframe(records, hide_index=True)
    stream = StringIO()
    writer = csv.DictWriter(stream, fieldnames=tuple(records[0]))
    writer.writeheader()
    writer.writerows(records)
    st.download_button(
        "Скачать строки CSV", stream.getvalue(), filename, mime="text/csv"
    )


def bar_chart(records: list[dict], field: str, title: str, tooltip: list[dict]) -> None:
    st.vega_lite_chart(
        records,
        {
            "mark": {"type": "bar", "cornerRadiusEnd": 3},
            "height": {"step": 24},
            "encoding": {
                "x": {"field": field, "type": "quantitative", "title": title},
                "y": {"field": "label", "type": "nominal", "sort": "-x", "title": None},
                "tooltip": [
                    {"field": "label", "type": "nominal", "title": "Название"},
                    *tooltip,
                ],
            },
        },
        width="stretch",
    )


def count_tooltip(field: str = "repository_count", title: str = "Репозитории") -> dict:
    return {"field": field, "type": "quantitative", "title": title, "format": ",d"}


def _clear_file_range() -> None:
    st.session_state["min_python_files"] = None
    st.session_state["max_python_files"] = None


def _file_range(directory: Path, report: str) -> tuple[int | None, int | None]:
    if report not in PYTHON_FILE_RANKINGS:
        return None, None
    if not (directory / f"{PYTHON_FILE_COVERAGE}.parquet").is_file():
        st.caption(
            "Для произвольного диапазона Python-файлов пересоберите отчёты Core."
        )
        return None, None
    st.caption(
        "Python-файлов в репозитории: границы включаются, пустое поле не ограничивает диапазон. "
        "Считаются уникальные содержимые, включая файлы без импортов и с ошибками разбора."
    )
    start, end = st.columns(2)
    lower = start.number_input(
        "От", min_value=0, value=None, step=1, key="min_python_files"
    )
    upper = end.number_input(
        "До", min_value=0, value=None, step=1, key="max_python_files"
    )
    if lower is not None or upper is not None:
        st.button("Сбросить диапазон", on_click=_clear_file_range)
    return lower, upper


def show_ranking(directory: Path, extended: Path | None = None) -> None:
    st.header("Распространённость")
    first, second, third = st.columns([2, 2, 1])
    choices = tuple(
        label
        for label, item in RANKINGS.items()
        if item.report != "module_symbols" or extended is not None
    )
    kind = first.selectbox("Отчёт", choices)
    search = second.text_input("Поиск по имени", placeholder="Например, pandas").strip()
    limit = third.slider("Показать топ", 5, 100, 15, step=5)
    report, label, filter_column = RANKINGS[kind]
    if report == "module_symbols" and extended is not None:
        directory = extended
        st.caption(
            "Фильтр по числу Python-файлов применяется только к основным отчётам Core."
        )
    lower, upper = _file_range(directory, report)
    if lower is not None and upper is not None and lower > upper:
        st.error("Значение «От» должно быть не больше значения «До».")
        return
    bounds = []
    bound_args = []
    if lower is not None:
        bounds.append("python_file_count >= ?")
        bound_args.append(lower)
    if upper is not None:
        bounds.append("python_file_count <= ?")
        bound_args.append(upper)
    source = report
    range_filter = ""
    rank_query = "SELECT * FROM report"
    rank_args: tuple = ()
    if bounds:
        condition = " AND ".join(bounds)
        range_filter = f"WHERE {condition}"
        spec = CORE_REPORTS[report]
        (population,) = rows(
            directory,
            PYTHON_FILE_COVERAGE,
            f"""SELECT coalesce(sum({spec.denominator}), 0) AS baseline,
                       coalesce(sum({spec.denominator}) FILTER (WHERE {condition}), 0) AS eligible
                FROM report""",
            *bound_args,
        )
        eligible = population["eligible"]
        st.caption(
            f"В знаменателе после фильтра: {display_number(eligible)}; "
            f"исключено: {display_number(population['baseline'] - eligible)}."
        )
        source = PYTHON_FILE_RANKINGS[report]
        rank_query = f"""
            SELECT {spec.dimensions}, sum(repository_count)::BIGINT AS repository_count,
                   ?::BIGINT AS eligible_repository_count
            FROM report {range_filter} GROUP BY {spec.dimensions}
        """
        rank_args = (eligible, *bound_args)
    filters = ["contains(lower(label), lower(?))"]
    args: list[object] = [search]
    filter_projection = f", {filter_column}" if filter_column else ""
    if filter_column == "is_relative":
        mode = st.radio(
            "Тип импорта", ("Абсолютные", "Относительные", "Все"), horizontal=True
        )
        if mode != "Все":
            filters.append("is_relative = ?")
            args.append(mode == "Относительные")
        label = f"({label}) || CASE WHEN is_relative THEN ' · отн.' ELSE '' END"
    elif filter_column == "dependency_type":
        options = rows(
            directory,
            source,
            f"SELECT DISTINCT dependency_type FROM report {range_filter} ORDER BY 1",
            *bound_args,
        )
        types = [row["dependency_type"] for row in options]
        chosen = st.selectbox("Тип зависимости", ("Все", *types))
        if chosen != "Все":
            filters.append("dependency_type = ?")
            args.append(chosen)
    show_share = st.toggle("Показывать долю вместо количества")
    if report == "top_declared":
        st.caption(
            "Знаменатель: репозитории с найденным пригодным манифестом, не все Python-репозитории."
        )
    else:
        st.caption(
            "Знаменатель: репозитории, где пригоден хотя бы один результат разбора Python."
        )
    if report in {
        "top_third_party_heuristic",
        "top_third_party_declared",
        "top_third_party_confirmed",
    }:
        st.caption(
            "Соответствие имени импорта дистрибутиву не доказывает выполнение кода. "
            "Build-зависимости и записи lock-файлов не подтверждают прямое соответствие."
            " В Python/TOML этой выборки пути отсутствуют: манифесты определяются по содержимому."
        )
    field = "share_pct" if show_share else "repository_count"
    args.append(limit)
    records = rows(
        directory,
        source,
        f"""SELECT label, repository_count, eligible_repository_count, share_pct
            FROM (
                SELECT {label} AS label, repository_count, eligible_repository_count,
                       100.0 * repository_count / nullif(eligible_repository_count, 0) AS share_pct
                       {filter_projection}
                FROM ({rank_query})
            ) WHERE {" AND ".join(filters)}
            ORDER BY {field} DESC NULLS LAST, label LIMIT ?""",
        *rank_args,
        *args,
    )
    if not records:
        st.info("Нет строк по выбранным фильтрам.")
        return
    bar_chart(
        records,
        field,
        "Доля, %" if show_share else "Репозитории",
        [
            count_tooltip(),
            {
                "field": "share_pct",
                "type": "quantitative",
                "title": "Доля, %",
                "format": ".2f",
            },
        ],
    )
    suffix = (
        f"-python-files-{lower if lower is not None else 'any'}-{upper if upper is not None else 'any'}"
        if bounds
        else ""
    )
    data_table(records, f"{report}{suffix}.csv")


def show_pairs(directory: Path) -> None:
    st.header("Совместное использование")
    limit = st.slider("Сколько популярных пакетов сравнить", 5, 30, 12)
    packages = [
        row["package"]
        for row in rows(
            directory,
            "top_third_party",
            "SELECT package FROM report ORDER BY repository_count DESC, package LIMIT ?",
            limit,
        )
    ]
    pairs = rows(
        directory,
        "package_cooccurrence",
        """SELECT package_a, package_b, repository_count FROM report
           WHERE list_contains(?, package_a) AND list_contains(?, package_b)
           ORDER BY repository_count DESC, package_a, package_b""",
        packages,
        packages,
    )
    st.caption(
        "Карта симметрична. Диагональ не рассчитывается; пустая ячейка означает, что для пары нет строки в отчёте."
    )
    if not pairs:
        st.info("В выбранном наборе нет наблюдаемых пар.")
        return
    st.vega_lite_chart(
        [
            {**row, "package_a": a, "package_b": b}
            for row in pairs
            for a, b in (
                (row["package_a"], row["package_b"]),
                (row["package_b"], row["package_a"]),
            )
        ],
        {
            "height": min(650, 28 * len(packages)),
            "mark": "rect",
            "encoding": {
                "x": {
                    "field": "package_a",
                    "type": "nominal",
                    "scale": {"domain": packages},
                    "title": None,
                },
                "y": {
                    "field": "package_b",
                    "type": "nominal",
                    "scale": {"domain": packages},
                    "title": None,
                },
                "color": {
                    "field": "repository_count",
                    "type": "quantitative",
                    "title": "Репозитории",
                },
                "tooltip": [
                    {"field": "package_a"},
                    {"field": "package_b"},
                    count_tooltip(),
                ],
            },
        },
        width="stretch",
    )
    data_table(pairs, "package_cooccurrence.csv")


def show_mismatches(directory: Path) -> None:
    st.header("Импорты и декларации")
    st.caption(
        "Отсутствие в отчёте не доказывает, что проект не использует или не объявляет пакет."
    )
    direction = st.radio(
        "Сравнение",
        ("import", "declaration"),
        horizontal=True,
        format_func={
            "import": "От импорта к декларации",
            "declaration": "От декларации к импорту",
        }.__getitem__,
    )
    left, right = st.columns(2)
    search = left.text_input("Пакет или модуль").strip()
    options = rows(
        directory,
        "dependency_mismatch",
        "SELECT DISTINCT status FROM report WHERE direction = ? ORDER BY 1",
        direction,
    )
    choice = right.selectbox(
        "Статус",
        ("Все", *(row["status"] for row in options)),
        format_func=lambda value: STATUSES.get(value, value),
    )
    records = rows(
        directory,
        "dependency_mismatch",
        """SELECT root_module, package, status, dependency_type, manifest_identity, evidence, repository_count
           FROM report WHERE direction = ? AND (? = 'Все' OR status = ?)
             AND contains(lower(coalesce(root_module, '') || ' ' || coalesce(package, '')), lower(?))
           ORDER BY repository_count DESC, status, root_module, package, dependency_type, manifest_identity, evidence LIMIT 100""",
        direction,
        choice,
        choice,
        search,
    )
    if records:
        st.caption(
            "До 100 строк по фильтрам. Один репозиторий может попасть в несколько строк, поэтому их нельзя складывать."
        )
        data_table(records, "dependency_mismatch.csv")
    else:
        st.info("Нет строк по выбранным фильтрам.")


def show_coverage(coverage: list[dict]) -> None:
    st.header("Покрытие и качество разбора")
    st.subheader("Зарегистрированные шарды")
    st.dataframe(
        [row for row in coverage if row["section"] == "shards"], hide_index=True
    )
    st.subheader("Статусы файлов")
    kind = st.radio("Источник", ("Python", "Манифесты"), horizontal=True)
    section = "python_parse" if kind == "Python" else "manifest_parse"
    records = [
        {
            "label": f"{row['subject']} · {STATUSES.get(row['status'], row['status'])}",
            "count": row["count"],
        }
        for row in coverage
        if row["section"] == section
    ]
    if records:
        bar_chart(records, "count", "Файлы", [count_tooltip("count", "Файлы")])
        data_table(records, f"{section}.csv")
    else:
        st.info("Нет результатов разбора для выбранного источника.")


def show_diagnostics(directory: Path) -> None:
    st.header("Диагностика данных")
    if not (directory / "quantiles.parquet").is_file():
        st.info(
            "Запустите `analyzer audit` для обработанных шардов. Эта страница не скачивает исходники и не считает аудит при открытии."
        )
        return
    coverage = rows(
        directory, "dataset_coverage", "SELECT * FROM report ORDER BY language"
    )
    st.dataframe(coverage, hide_index=True)
    st.caption(
        "Доля шардов не равна доле проанализированных репозиториев. Файлы одного репозитория могут лежать в других шардах."
    )
    view = st.radio(
        "Диагностика",
        ("Распределения", "Влияние общих файлов", "Классификация", "Стабильность"),
        horizontal=True,
    )
    if view == "Распределения":
        label = st.selectbox(
            "Распределение", ("Репозиториев на файл", "Файлов на репозиторий")
        )
        metric = (
            "repos_per_file" if label == "Репозиториев на файл" else "files_per_repo"
        )
        st.dataframe(
            rows(
                directory,
                "quantiles",
                "SELECT * EXCLUDE(metric) FROM report WHERE metric = ?",
                metric,
            ),
            hide_index=True,
        )
        records = rows(
            directory,
            "distributions",
            """
            SELECT CASE WHEN upper IS NULL THEN lower::VARCHAR || '+'
                        WHEN lower = upper THEN lower::VARCHAR
                        ELSE lower::VARCHAR || '–' || upper::VARCHAR END AS label, observations
            FROM report WHERE metric = ? ORDER BY lower
        """,
            metric,
        )
        st.vega_lite_chart(
            records,
            {
                "mark": "bar",
                "encoding": {
                    "x": {
                        "field": "label",
                        "type": "ordinal",
                        "sort": None,
                        "title": label,
                    },
                    "y": {
                        "field": "observations",
                        "type": "quantitative",
                        "scale": {"type": "log"},
                        "title": "Наблюдения (логарифмическая шкала)",
                    },
                    "tooltip": [
                        {"field": "label"},
                        count_tooltip("observations", "Наблюдения"),
                    ],
                },
            },
        )
        st.caption(
            "Перцентили дискретные; считаются уникальные связи файла с репозиторием."
        )
    elif view == "Влияние общих файлов":
        st.caption(
            "Пороги исключают файл, а не репозиторий. Знаменатель во всех сценариях — "
            "репозитории с пригодным Python-разбором до применения порога."
        )
        focus = st.text_input("Название пакета", placeholder="django").strip()
        sensitivity = rows(
            directory,
            "sensitivity",
            """
            SELECT scenario, max_fanout, package, repository_count, share_pct, position, eligible_baseline, eligible_filtered
            FROM report
            WHERE package IN (
                SELECT package FROM report
                WHERE scenario = 'baseline' AND contains(lower(package), lower(?))
                ORDER BY position, package LIMIT 15
            )
            ORDER BY original_count DESC, package, max_fanout DESC NULLS FIRST
        """,
            focus,
        )
        if sensitivity:
            names = {
                row["scenario"]: "Без фильтра"
                if row["max_fanout"] is None
                else f"До {display_number(row['max_fanout'])}"
                for row in sensitivity
            }
            for row in sensitivity:
                row["scenario"] = names[row["scenario"]]
            st.vega_lite_chart(
                sensitivity,
                {
                    "mark": "bar",
                    "height": {"step": 31},
                    "encoding": {
                        "x": {
                            "field": "share_pct",
                            "type": "quantitative",
                            "title": "Доля от пригодного Python-разбора до порога, %",
                        },
                        "y": {
                            "field": "package",
                            "type": "nominal",
                            "sort": None,
                            "title": None,
                        },
                        "yOffset": {"field": "scenario", "sort": list(names.values())},
                        "color": {
                            "field": "scenario",
                            "title": "Репозиториев на файл",
                            "sort": list(names.values()),
                        },
                        "tooltip": [
                            {"field": "package"},
                            {"field": "scenario"},
                            count_tooltip(),
                            {"field": "position", "title": "Позиция"},
                        ],
                    },
                },
            )
            data_table(sensitivity, "sensitivity.csv")
        else:
            st.info("Нет пакетов по выбранному фильтру.")
        root = st.selectbox(
            "Топ-20 файлов с импортом", ("django", "numpy", "typing_extensions")
        )
        files = rows(
            directory,
            "top_files",
            "SELECT * FROM report WHERE root_module = ? ORDER BY position",
            root,
        )
        if files:
            data_table(files, f"{root}-top-files.csv")
        else:
            st.info("Нет файлов с этим импортом.")
    elif view == "Классификация":
        classifications = {
            "stdlib": "Стандартная библиотека",
            "third_party_direct": "С совпадением в декларации",
            "third_party_structural": "Декларация из структуры файла",
            "third_party_confirmed": "Манифест подтверждён путём",
            "third_party_heuristic": "Эвристика без декларации",
            "ambiguous": "Неоднозначное",
            "unknown": "Неизвестное",
            "relative": "Относительное",
        }
        observations = rows(
            directory,
            "classification",
            "SELECT * FROM report ORDER BY observations DESC",
        )
        if observations:
            for row in observations:
                row["label"] = classifications.get(
                    row["classification"], row["classification"]
                )
            bar_chart(
                observations,
                "share_pct",
                "Доля, %",
                [count_tooltip("observations", "Связки репозиторий–модуль")],
            )
            data_table(observations, "classification.csv")
        st.caption(
            "Знаменатель: все связки репозиторий–корневой модуль–тип относительности, "
            "включая неизвестные и неоднозначные. Это доля связок, не доля репозиториев."
        )
    else:
        checkpoints = rows(
            directory,
            "trajectory",
            "SELECT DISTINCT python_shards FROM report ORDER BY 1",
        )
        if len(checkpoints) < 2:
            st.info(
                "Пока доступна одна контрольная точка. Тренд и корреляция Спирмена появятся после следующего вложенного этапа с неизменным набором TOML/INI-шардов."
            )
            return
        st.caption(
            "Только вложенные наборы Python-шардов с одинаковыми внешними манифестами. "
            "Знаменатель каждой точки — репозитории с пригодным Python-разбором на данном этапе. "
            "Стабильность не доказывает отсутствие смещения."
        )
        trajectory = rows(
            directory,
            "trajectory",
            """
            SELECT * FROM report WHERE package IN (
                SELECT package FROM report WHERE python_shards = (SELECT max(python_shards) FROM report)
                ORDER BY position, package LIMIT 10
            ) ORDER BY python_shards, position, package
        """,
        )
        st.vega_lite_chart(
            trajectory,
            {
                "mark": {"type": "line", "point": True},
                "encoding": {
                    "x": {
                        "field": "python_shards",
                        "type": "ordinal",
                        "title": "Обработано Python-шардов",
                    },
                    "y": {
                        "field": "share_pct",
                        "type": "quantitative",
                        "title": "Доля от пригодного Python-разбора этапа, %",
                    },
                    "color": {"field": "package", "title": "Пакет"},
                    "tooltip": [
                        {"field": "package"},
                        {"field": "python_shards"},
                        {"field": "position"},
                        {"field": "share_pct", "format": ".2f"},
                    ],
                },
            },
        )
        st.dataframe(
            rows(directory, "spearman", "SELECT * FROM report ORDER BY current_shards"),
            hide_index=True,
        )
        st.caption(
            "Спирмен по пакетам, присутствующим в обеих соседних точках; равным значениям присваивается средний ранг."
        )


def matching_extended(root: Path, core: Path) -> Path | None:
    try:
        extended = report_directory(root, mode="extended")
        a, b = (
            json.loads((directory / "metadata.json").read_text())
            for directory in (core, extended)
        )
    except OSError, ValueError:
        return None
    scope = ("inputs", "sample_sha256", "aggregation_version")
    if (
        all(a[k] == b[k] for k in scope)
        and a["settings"]["resolution_sha256"] == b["settings"]["resolution_sha256"]
    ):
        return extended
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Статистика Python Ecosystem Analyzer")
    parser.add_argument("--reports-dir", type=Path, default=Path("data/analytics"))
    root = parser.parse_args().reports_dir.resolve()
    st.set_page_config(page_title="Экосистема Python", layout="wide")
    st.title("Экосистема Python")
    try:
        directory = report_directory(root)
    except (OSError, ValueError) as error:
        st.error(
            f"Нет согласованного поколения отчётов в {root}: {error}. Запустите `analyzer aggregate`."
        )
        st.stop()
    extended = matching_extended(root, directory)
    coverage = rows(
        directory,
        "coverage",
        "SELECT * FROM report ORDER BY scope, section, subject, status, metric",
    )
    metrics = {
        row["status"]: row["count"]
        for row in coverage
        if row["section"] == "repositories"
    }
    sampled = any(row["scope"] == "repository_sample" for row in coverage)
    shard_counts = [
        f"{row['subject']}: {display_number(row['count'])}"
        for row in coverage
        if row["section"] == "shards"
        and row["status"] == "COMPLETED"
        and row["metric"] == "shards"
    ]
    scope = (
        "Выборка репозиториев"
        if sampled
        else "Все наблюдения в обработанных шардах, не выборка по sample.parquet"
    )
    st.caption(
        f"{scope}. Шарды со статусом COMPLETED: {', '.join(shard_counts) or 'нет'}."
    )
    st.caption(
        "Партиция Text не обрабатывается: покрытие requirements.txt неполное. "
        "В источнике нет путей файлов и метаданных репозиториев: нельзя надёжно "
        "распознать форки, vendored-код и абсолютные локальные импорты."
    )
    for column, (label, key) in zip(
        st.columns(4),
        (
            ("Python-репозитории", "python_observed"),
            ("С пригодным Python-разбором", "python_eligible"),
            ("С найденным манифестом", "manifest_eligible"),
            ("С разбором и манифестом", "python_and_manifest_eligible"),
        ),
        strict=True,
    ):
        column.metric(label, display_number(metrics.get(key)))
    st.caption(
        "Последний показатель — пересечение двух групп, а не число валидных Python-репозиториев."
    )
    st.sidebar.caption(f"Parquet: `{directory}`")
    section = st.sidebar.radio(
        "Раздел",
        (
            "Пакеты и импорты",
            "Совместное использование",
            "Импорты и декларации",
            "Покрытие",
            "Диагностика данных",
        ),
    )
    if section == "Пакеты и импорты":
        show_ranking(directory, extended)
    elif section == "Совместное использование":
        if extended is None:
            st.info(
                "Нет расширенных отчётов для этого набора шардов. Запустите `analyzer aggregate --mode extended`."
            )
        else:
            show_pairs(extended)
    elif section == "Импорты и декларации":
        if extended is None:
            st.info(
                "Нет расширенных отчётов для этого набора шардов. Запустите `analyzer aggregate --mode extended`."
            )
        else:
            show_mismatches(extended)
    elif section == "Покрытие":
        show_coverage(coverage)
    else:
        try:
            diagnostic = diagnostic_directory(root, directory)
        except (OSError, ValueError) as error:
            st.info(
                f"Диагностика недоступна: {error}. Запустите `analyzer audit` для этого поколения."
            )
        else:
            show_diagnostics(diagnostic)


if __name__ == "__main__":
    main()
