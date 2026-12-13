"""Presentation only. Report strings in HTML must be escaped; counts stay numeric."""

from base64 import b64encode
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cache
from html import escape
from typing import NamedTuple

import streamlit as st
from streamlit.delta_generator import DeltaGenerator


@cache
def _illustration(size: int, art: str, color: str = "currentColor") -> str:
    # st.html sanitizes inline SVG. Only the static artwork below goes into images.
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {size} {size}" '
        f'color="{color}" stroke-linejoin="round" stroke-linecap="round">{art}</svg>'
    )
    return f'<img alt="" src="data:image/svg+xml;base64,{b64encode(svg.encode()).decode()}">'


_LOGO = _illustration(
    48,
    """
    <path fill="#3568e9" d="M23 2C13 2 12 5 12 10v5h12v2H9C3 17 1 21 1 27s3 9 8 9h2v-5c0-6 4-9 9-9h10c4 0 6-2 6-6V9c0-5-4-7-13-7Z"/>
    <path fill="#ffba36" d="M25 46c10 0 11-3 11-8v-5H24v-2h15c6 0 8-4 8-10s-3-9-8-9h-1v5c0 5-4 8-9 8H19c-4 0-6 2-6 6v8c0 5 4 7 12 7Z"/>
    <circle cx="18" cy="9" r="2.1" fill="white"/><circle cx="30" cy="39" r="2.1" fill="white"/>
    """,
)
BRAND = f'<div class="brand">{_LOGO}<h1>Экосистема Python</h1></div>'

# Each illustration shares an 80 × 80 canvas and a single accent colour.
_LAYERS = """
<path fill="currentColor" d="m8 51 32-17 32 17v6L40 74 8 57Z"/>
<path fill="#fff" opacity=".35" d="m8 51 32-17 32 17-32 17Z"/>
<path fill="currentColor" d="m8 37 32-17 32 17v6L40 60 8 43Z"/>
<path fill="#fff" opacity=".55" d="m8 37 32-17 32 17-32 17Z"/>
<path fill="currentColor" d="M8 23 40 6l32 17v6L40 46 8 29Z"/>
<path fill="#fff" opacity=".74" d="M8 23 40 6l32 17-32 17Z"/>
<path fill="none" stroke="currentColor" stroke-width="1.6" d="M8 23 40 6l32 17-32 17Z"/>
<path fill="#fff" opacity=".24" d="m8 23 32 17v6L8 29Zm0 14 32 17v6L8 43Zm0 14 32 17v6L8 57Z"/>
"""
_CODE = """
<g transform="translate(7 23) skewY(-14)">
  <rect x="5" y="3" width="59" height="47" rx="7" fill="currentColor"/>
  <rect width="59" height="47" rx="6" fill="white"/>
  <rect width="59" height="47" rx="6" fill="currentColor" opacity=".16"/>
  <path d="M0 13V6q0-6 6-6h47q6 0 6 6v7Z" fill="currentColor" opacity=".55"/>
  <g fill="white"><circle cx="7" cy="7" r="1.6"/><circle cx="13" cy="7" r="1.6"/><circle cx="19" cy="7" r="1.6"/></g>
  <g stroke="currentColor" fill="none">
    <rect width="59" height="47" rx="6" stroke-width="1.6"/>
    <path d="m20 23-7 6 7 6m17-12 7 6-7 6m-6-15-5 18" stroke-width="3.5"/>
  </g>
</g>
<circle cx="60" cy="57" r="13" fill="currentColor" stroke="white" stroke-width="2"/>
<path d="m54.5 57 4 4 7-8" fill="none" stroke="white" stroke-width="3"/>
"""
_MANIFEST = """
<g transform="translate(14 19) skewY(-13)">
  <rect x="9" y="5" width="45" height="55" rx="6" fill="currentColor" opacity=".36"/>
  <path d="M6 0h24l16 16v34q0 6-6 6H6q-6 0-6-6V6Q0 0 6 0Z" fill="white"/>
  <path d="M6 0h24l16 16v34q0 6-6 6H6q-6 0-6-6V6Q0 0 6 0Z" fill="currentColor" fill-opacity=".17" stroke="currentColor" stroke-width="1.8"/>
  <path d="M30 0v12q0 4 4 4h12Z" fill="currentColor" opacity=".75"/>
  <path d="M10 15h9m-9 11h24M10 35h24M10 44h15" fill="none" stroke="currentColor" stroke-width="3.8"/>
</g>
"""
_INTERSECTION = """
<g transform="rotate(-30 40 40)" stroke="currentColor" stroke-width="2">
  <circle cx="28" cy="40" r="22" fill="currentColor" fill-opacity=".16"/>
  <circle cx="52" cy="40" r="22" fill="currentColor" fill-opacity=".35"/>
  <path d="M40 21.56a22 22 0 0 1 0 36.88 22 22 0 0 1 0-36.88Z" fill="currentColor"/>
</g>
"""
_TREE = """
<g transform="translate(0 2) skewY(-7)" stroke="currentColor" stroke-width="3">
  <path d="M40 22v14H15v17m25-17h25v17M40 36v17" fill="none"/>
  <rect x="29" y="5" width="22" height="18" rx="5" fill="currentColor"/>
  <g fill="currentColor" fill-opacity=".24">
    <rect x="6" y="53" width="18" height="17" rx="5"/>
    <rect x="31" y="53" width="18" height="17" rx="5"/>
    <rect x="56" y="53" width="18" height="17" rx="5"/>
  </g>
</g>
"""
_AVERAGE = """
<g fill="currentColor">
  <rect x="7" y="44" width="17" height="26" rx="4" opacity=".42"/>
  <rect x="31" y="10" width="17" height="60" rx="4" opacity=".95"/>
  <rect x="55" y="29" width="17" height="41" rx="4" opacity=".65"/>
</g>
<path d="M3 35h74" stroke="white" stroke-width="7"/>
<path d="M3 35h74" stroke="currentColor" stroke-width="3" stroke-dasharray="6 6"/>
"""
_LOCK = """
<g transform="translate(0 8) skewY(-10)">
  <path d="M26 34V22a14 14 0 0 1 28 0v12" fill="none" stroke="currentColor" stroke-width="6"/>
  <rect x="17" y="32" width="51" height="39" rx="8" fill="currentColor" opacity=".48"/>
  <rect x="12" y="28" width="51" height="39" rx="8" fill="white"/>
  <rect x="12" y="28" width="51" height="39" rx="8" fill="currentColor" fill-opacity=".2" stroke="currentColor" stroke-width="2"/>
  <circle cx="38" cy="44" r="6" fill="currentColor"/>
  <path d="M38 46v9" stroke="currentColor" stroke-width="5"/>
</g>
"""
_REPOSITORY_ICONS = (_LAYERS, _CODE, _MANIFEST, _INTERSECTION)
_SOURCE_ICONS = {
    "Python": (_LAYERS, _CODE, _TREE, _AVERAGE),
    "TOML": (_LAYERS, _MANIFEST, _LOCK, _LOCK),
}
_ICON_COLORS = ("#487bfa", "#0eb49b", "#9061ed", "#f69a2e")
_CHART_COLORS = ("#416df5", "#16b9a6", "#ffb349", "#9167ed", "#ed7294")


class Metric(NamedTuple):
    label: str
    value: int | str | None
    detail: str = ""


def display_number(value: int | None) -> str:
    return "—" if value is None else f"{value:,}".replace(",", "\u202f")


def _percent(value: float | None) -> str:
    if value is None:
        return "—"
    if 0 < value < 0.01:
        return "<0,01 %"
    return f"{value:.2f} %".replace(".", ",")


def metric_cards(*metrics: Metric, source: str | None = None) -> None:
    cards = []
    icons = _SOURCE_ICONS[source] if source else _REPOSITORY_ICONS
    for (label, value, detail), art, color in zip(
        metrics, icons, _ICON_COLORS, strict=True
    ):
        icon = _illustration(80, art, color)
        number = value if isinstance(value, str) else display_number(value)
        note = f"<small>{escape(detail)}</small>" if detail else ""
        cards.append(
            f'<div class="kpi"><div><span>{escape(label)}</span>'
            f"<strong>{escape(number)}</strong>{note}</div>{icon}</div>"
        )
    st.html(f'<div class="metrics">{"".join(cards)}</div>')


def source_toolbar(
    title: str,
    prompt: str,
    key: str,
    sizes: tuple[int, ...] = (10, 15, 25, 50, 100),
) -> tuple[str, int, DeltaGenerator]:
    with st.container(
        key="ranking_title", horizontal=True, vertical_alignment="center"
    ):
        st.subheader(title, anchor=False)
        search = st.text_input(
            prompt,
            placeholder=prompt,
            icon=":material/search:",
            label_visibility="collapsed",
            key=f"{key}_search",
        ).strip()
        limit = st.selectbox(
            "Показать топ",
            sizes,
            format_func=lambda n: f"Топ-{n}",
            label_visibility="collapsed",
            width=108,
            key=f"{key}_size",
        )
        export = st.container(width=76)
    return search, limit, export


def ranking_chart(
    records: list[dict],
    name: str,
    share: bool,
    *,
    files: bool = False,
    unit: str | None = None,
) -> None:
    """The numeric cells are also the text alternative for the bars."""
    count = "count" if files else "repository_count"
    unit = unit or ("Файлы" if files else "Репозитории")
    maximum = 100 if share else records[0][count]
    field = "share_pct" if share else count
    body = []
    for rank, row in enumerate(records, 1):
        width = 100 * (row[field] or 0) / maximum if maximum else 0
        label = escape(row["label"])
        body.append(
            f'<tr><td>{rank}</td><th scope="row" title="{label}">{label}</th>'
            f'<td aria-hidden="true"><div class="track"><div style="width:{width:.5f}%"></div></div></td>'
            f"<td>{display_number(row[count])}</td>"
            f"<td>{escape(_percent(row['share_pct']))}</td></tr>"
        )
    scale = "Шкала от 0 до 100 %" if share else "За максимум принят первый результат"
    st.html(
        f'<div class="ranking" tabindex="0" role="region" aria-label="Рейтинг. {scale}">'
        f'<table class="{"by-share" if share else "by-count"}">'
        f'<thead><tr><th>№</th><th>{name}</th><th aria-hidden="true"></th>'
        f"<th>{escape(unit)}</th><th>Доля</th></tr></thead>"
        f"<tbody>{''.join(body)}</tbody></table></div>"
    )


def insight_cards(names: dict, packages: dict) -> None:
    def card(title: str, count: int, total: int, detail: str) -> str:
        value = _percent(100 * count / total if total else None)
        text = (
            f"{display_number(count)} из {display_number(total)} {detail}"
            if total
            else "Нет наблюдений для расчёта."
        )
        return f"<div><b>{title}</b><strong>{escape(value)}</strong><span>{text}</span></div>"

    rare = card(
        "Редкие имена",
        names["singletons"],
        names["names"],
        "имён абсолютных импортов встретились лишь в одном репозитории.",
    )
    head = card(
        f"Доля топ-{min(100, names['names'])} имён"
        if names["names"]
        else "Частые имена",
        names["top_links"],
        names["links"],
        "связок «репозиторий — имя» приходятся на самые частые абсолютные импорты.",
    )
    matches = card(
        "Пакет указан в зависимостях",
        packages["links"] - packages["heuristic"],
        packages["links"],
        "пар «репозиторий — пакет» содержат и импорт, и прямую зависимость. "
        "Доля зависит от того, какие файлы попали в выборку.",
    )
    st.html(f'<div class="insights">{rare}{head}{matches}</div>')


def package_comparison(records: list[dict], limit: int) -> None:
    def cell(rank: int | None, count: int | None) -> str:
        if rank is None:
            return "<td>—</td>"
        style = "in-top" if rank <= limit else "outside"
        return (
            f'<td><b class="{style}">№ {display_number(rank)}</b> '
            f"<span>{display_number(count)}</span></td>"
        )

    highlight = ""
    matched = (r for r in records if r["import_rank"] and r["declaration_rank"])
    gap = max(
        matched,
        key=lambda r: abs(r["import_rank"] - r["declaration_rank"]),
        default=None,
    )
    if gap and gap["import_rank"] != gap["declaration_rank"]:
        highlight = (
            '<div class="rank-gap">Самый большой разрыв в таблице у '
            f"<b>{escape(gap['package'])}</b>: № {display_number(gap['import_rank'])} по импортам "
            f"и № {display_number(gap['declaration_rank'])} по зависимостям.</div>"
        )

    body = "".join(
        f'<tr><th scope="row">{escape(row["package"])}</th>'
        f"{cell(row['import_rank'], row['imports'])}"
        f"{cell(row['declaration_rank'], row['declarations'])}</tr>"
        for row in records
    )
    st.html(
        f'{highlight}<div class="comparison" tabindex="0" role="region" aria-label="Места пакетов в двух рейтингах">'
        "<table><thead><tr><th>Пакет</th><th>Импорты</th><th>Зависимости</th></tr></thead>"
        f"<tbody>{body}</tbody></table></div>"
    )


@contextmanager
def overview_panels(
    coverage: list[dict],
    *,
    title: str,
    help_text: str,
    groups: dict[str, int],
    unit: str = "записей",
) -> Iterator[None]:
    with st.container(key="overview"):
        chart, details = st.columns([2.15, 1], gap="medium")
        with chart.container(key="ranking"):
            yield
        with details.container(key="composition"):
            st.subheader(title, anchor=False, help=help_text)
            _composition(groups, unit)
        with details.container(key="shard_summary"):
            st.subheader(
                "Покрытие шардов",
                anchor=False,
                help="Обработанные шарды из числа зарегистрированных. Это не доля репозиториев.",
            )
            shard_progress(coverage)


def _composition(groups: dict[str, int], unit: str) -> None:
    total = sum(groups.values())
    if not total:
        st.info("В наборе нет записей для диаграммы.")
        return
    offset = 0.0
    segments, legend = [], []
    for index, (label, count) in enumerate(groups.items()):
        color = _CHART_COLORS[index]
        pct = 100 * count / total
        title = f"{escape(label)}: {display_number(count)}"
        if count:
            end = offset + pct
            gap = min(0.42, pct / 4) if count < total else 0
            segments.append(
                f"{color} {offset}% {end - gap}%, white {end - gap}% {end}%"
            )
            offset = end
        legend.append(
            f'<div title="{title}"><i style="background:{color}"></i>'
            f"<span>{escape(label)}</span><b>{escape(_percent(pct))}</b></div>"
        )
    st.html(
        f'<div class="mix"><div class="donut" style="background:conic-gradient({",".join(segments)})">'
        f"<div><strong>{display_number(total)}</strong>{escape(unit)}</div>"
        f'</div><div class="legend">{"".join(legend)}</div></div>'
    )


def shard_progress(coverage: list[dict]) -> None:
    totals: dict[str, int] = {}
    completed: dict[str, int] = {}
    for row in coverage:
        if row["section"] == "shards" and row["metric"] == "shards":
            language = row["subject"]
            totals[language] = totals.get(language, 0) + row["count"]
            if row["status"] == "COMPLETED":
                completed[language] = row["count"]
    if not totals:
        st.info("Нет зарегистрированных шардов.")
        return
    bars = []
    for language, total in totals.items():
        done = completed.get(language, 0)
        pct = 100 * done / total if total else 0
        bars.append(
            f'<div class="shard"><div><b>{escape(language)}</b>'
            f"<span>{display_number(done)} из {display_number(total)}</span>"
            f"<b>{escape(_percent(pct))}</b></div>"
            f'<div class="track"><div style="width:{pct}%"></div></div></div>'
        )
    st.html(f'<div class="shards">{"".join(bars)}</div>')
