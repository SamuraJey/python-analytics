from html import escape
from pathlib import Path

import streamlit as st

from analyzer.dashboard_data import download, rows
from analyzer.dashboard_visuals import _percent, display_number, package_comparison

_MODES = {
    "ranks": "Места в рейтингах",
    "imports": "Импорт без записи в TOML",
    "declarations": "Запись в TOML без импорта",
}


def _summary(imports: int, declarations: int, matches: int) -> None:
    def card(title: str, total: int, detail: str) -> str:
        rate = _percent(100 * matches / total if total else None)
        text = (
            f"{display_number(matches)} из {display_number(total)} {detail}"
            if total
            else "Нет наблюдений для расчёта."
        )
        return f"<div><b>{title}</b><strong>{escape(rate)}</strong><span>{text}</span></div>"

    both = card(
        "Совпадения двух источников",
        imports + declarations - matches,
        "пар «репозиторий — пакет» из Python или TOML найдены в обоих источниках.",
    )
    declared = card(
        "Для импорта найдена зависимость",
        imports,
        f"пар с импортом. Без записи в TOML: {display_number(imports - matches)}.",
    )
    imported = card(
        "Для зависимости найден импорт",
        declarations,
        f"пар с записью в TOML. Без импорта: {display_number(declarations - matches)}.",
    )
    st.html(f'<div class="insights">{both}{declared}{imported}</div>')


def _package_ranks(
    directory: Path, search: str, limit: int, by_gap: bool
) -> list[dict]:
    # Bound each list separately: many packages can tie at the cutoff.
    selection = (
        """SELECT * FROM filtered WHERE rank_gap > 0
           ORDER BY rank_gap DESC, package LIMIT ?"""
        if by_gap
        else """, leaders AS (
                    (SELECT * FROM filtered WHERE import_rank IS NOT NULL
                     ORDER BY import_rank, package LIMIT ?)
                    UNION
                    (SELECT * FROM filtered WHERE declaration_rank IS NOT NULL
                     ORDER BY declaration_rank, package LIMIT ?)
                )
                SELECT * FROM leaders
                ORDER BY least(import_rank, declaration_rank), import_rank, declaration_rank, package"""
    )
    return rows(
        directory,
        "source_comparison",
        f""", ranked AS (
                SELECT package, imports, declarations, matches,
                       CASE WHEN imports > 0 THEN rank() OVER (ORDER BY imports DESC) END AS import_rank,
                       CASE WHEN declarations > 0 THEN rank() OVER (ORDER BY declarations DESC) END AS declaration_rank
                FROM report
            ), filtered AS (
                SELECT *, abs(import_rank - declaration_rank) AS rank_gap
                FROM ranked WHERE contains(package, lower(?))
            ) {selection}""",
        search,
        *((limit,) if by_gap else (limit, limit)),
    )


def _mismatches(directory: Path, mode: str, search: str, limit: int) -> list[dict]:
    source = "imports" if mode == "imports" else "declarations"
    return rows(
        directory,
        "source_comparison",
        f""", ranked AS (
                SELECT package, imports, declarations, matches,
                       {source} - matches AS unmatched,
                       rank() OVER (ORDER BY {source} - matches DESC) AS mismatch_rank
                FROM report WHERE {source} > matches
            )
            SELECT *, 100.0 * unmatched / {source} AS share_pct
            FROM ranked WHERE contains(package, lower(?))
            ORDER BY mismatch_rank, package LIMIT ?""",
        search,
        limit,
    )


def _mismatch_table(records: list[dict], mode: str) -> None:
    heading = "Без записи в TOML" if mode == "imports" else "Без импорта"
    body = "".join(
        f'<tr><th scope="row">№ {display_number(row["mismatch_rank"])} · {escape(row["package"])}</th>'
        f"<td><span>{display_number(row['unmatched'])}</span> из {display_number(row[mode])}</td>"
        f"<td><span>{escape(_percent(row['share_pct']))}</span>"
        f'<div class="track" aria-hidden="true"><div style="width:{row["share_pct"]:.5f}%"></div></div></td></tr>'
        for row in records
    )
    st.html(
        f'<div class="comparison" tabindex="0" role="region" aria-label="{heading}">'
        f"<table><thead><tr><th>Место и пакет</th><th>{heading}</th><th>Доля</th></tr></thead>"
        f"<tbody>{body}</tbody></table></div>"
    )


def _methodology() -> None:
    with st.expander("Какие репозитории и пакеты сравниваем", icon=":material/info:"):
        st.write(
            "Нужны хотя бы один успешно разобранный Python-файл и один успешно разобранный "
            "`pyproject.toml`. Исключаем репозитории с неполным разбором Python-файлов "
            "или частичным разбором `pyproject.toml`."
        )
        st.write(
            "В TOML учитываем прямые зависимости для запуска, дополнительных функций и "
            "разработки. Не учитываем зависимости для сборки, lock-файлы и `setup.py`."
        )
        st.write(
            "В Python берём только абсолютные импорты распознанных сторонних пакетов. "
            "Словарь связывает имена модулей с пакетами, например `PIL` с `pillow`. "
            "Если имени нет в словаре, ищем его после нормализации среди зависимостей "
            "того же репозитория. Поэтому TOML помогает распознать часть импортов."
        )
        st.write(
            "Импорт в коде не означает, что код выполнялся. Если совпадения нет, "
            "возможно, не хватило файлов или не удалось сопоставить имена. "
            "Это не доказывает ошибку в зависимостях или то, что пакет не используется."
        )


def show_comparison(directory: Path) -> None:
    st.header("Импорты Python и зависимости из TOML", anchor=False)
    (cohort,) = rows(directory, "source_cohort", "SELECT repository_count FROM report")
    if not cohort["repository_count"]:
        st.info("Нет репозиториев, которые удовлетворяют условиям сравнения.")
        _methodology()
        return

    st.caption(
        f"Репозиториев для сравнения: {display_number(cohort['repository_count'])}. "
        "Совпадение — импорт и прямая зависимость в одном репозитории. "
        "Повторы пакета в нём считаем один раз."
    )
    (totals,) = rows(
        directory,
        "source_comparison",
        """SELECT sum(imports) AS imports, sum(declarations) AS declarations,
                  sum(matches) AS matches FROM report""",
    )
    if not (totals["imports"] or totals["declarations"]):
        st.info("Нет распознанных сторонних импортов и прямых зависимостей в TOML.")
        _methodology()
        return
    _summary(**totals)
    _methodology()

    mode = st.radio(
        "Что сравнить",
        tuple(_MODES),
        format_func=_MODES.__getitem__,
        key="comparison_mode",
        horizontal=True,
        label_visibility="collapsed",
    )
    with st.container(
        key="comparison_filters", horizontal=True, vertical_alignment="center"
    ):
        search = st.text_input(
            "Поиск по имени пакета",
            placeholder="Поиск по пакету",
            icon=":material/search:",
            key="comparison_search",
            label_visibility="collapsed",
            width=230,
        ).strip()
        limit = st.selectbox(
            "Размер списка",
            (10, 20, 50, 100),
            format_func=lambda n: f"Топ-{n}",
            key="comparison_size",
            label_visibility="collapsed",
            width=115,
        )
        if mode == "ranks":
            by_gap = st.toggle("По разрыву мест", key="comparison_gap")
            records = _package_ranks(directory, search, limit, by_gap)
        else:
            records = _mismatches(directory, mode, search, limit)
        if records:
            download(records, f"source_comparison-{mode}.csv")
        st.caption(f"Показано пакетов: {display_number(len(records))}")

    if not records:
        if search:
            st.info("В этом списке нет пакетов по вашему запросу. Измените поиск.")
        elif mode == "ranks":
            st.info("Нет пакетов с разными местами в двух рейтингах.")
        else:
            st.info("В этом направлении расхождений нет.")
        return
    if mode == "ranks":
        selection = (
            "Пакеты с наибольшей разницей мест в двух рейтингах."
            if by_gap
            else f"До {limit} пакетов из каждого списка. Прочерк — нет наблюдений."
        )
        st.caption(
            f"{selection} Рядом с местом — число репозиториев. "
            f"Цветом отмечены места в общем топ-{limit}."
        )
        package_comparison(records, limit)
    else:
        base = "с импортом пакета" if mode == "imports" else "с записью о пакете в TOML"
        st.caption(
            "Сортируем по числу репозиториев без совпадения. "
            f"Долю считаем среди всех репозиториев {base}. "
            "Расхождение может быть связано с неполными данными или разницей в именах."
        )
        _mismatch_table(records, mode)
    st.caption(
        "Поиск не меняет места и сводку. При равном числе репозиториев место общее, "
        "пакеты с одинаковым местом отбираем по алфавиту."
    )
