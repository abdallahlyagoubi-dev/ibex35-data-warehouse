"""Two charts from the finished warehouse, each as a light and a dark PNG plus its data as CSV.

- volatility: how nervous each market was, day by day (the median company's volatility)
- dollar: what the exchange rate added to or took from US returns for a euro investor

    python -m ibex_pipeline report --out docs/charts
"""

from __future__ import annotations

import csv
import logging
from pathlib import Path

import psycopg

from .config import Settings

log = logging.getLogger(__name__)

# The median, so a single company in trouble doesn't move the line.
VOLATILITY = """
select r.trade_date, m.market_name,
       100 * percentile_cont(0.5) within group (order by r.volatility_20d) as volatility_pct
from analytics.daily_returns r
join marts.dim_company c using (symbol)
join marts.dim_market m using (market_key)
where r.volatility_20d is not null
group by r.trade_date, m.market_name
order by r.trade_date, m.market_name
"""

DOLLAR = """
with yearly as (
    select r.symbol, extract(year from r.trade_date)::int as year,
           exp(sum(ln(1 + r.daily_return))) - 1     as return_usd,
           exp(sum(ln(1 + r.daily_return_eur))) - 1 as return_eur
    from analytics.daily_returns r
    join marts.dim_company c using (symbol)
    where c.market_code = 'US' and r.daily_return is not null
    group by r.symbol, year
)
select year, 100 * avg(return_usd) as return_usd_pct, 100 * avg(return_eur) as return_eur_pct,
       100 * avg(return_eur - return_usd) as dollar_effect_pts
from yearly
group by year
order by year
"""

THEMES = {
    "light": {"surface": "#ffffff", "ink": "#191919", "muted": "#666666", "grid": "#e7e7e7",
              "axis": "#c2c2c2", "blue": "#257de0", "orange": "#f47230", "red": "#ec4647"},
    "dark": {"surface": "#191919", "ink": "#efefef", "muted": "#9c9c9c", "grid": "#303030",
             "axis": "#474747", "blue": "#338ced", "orange": "#e76624", "red": "#eb6263"},
}


def _figure(theme: dict, title: str, subtitle: str, height: float):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(9, height), dpi=200, facecolor=theme["surface"])
    ax.set_facecolor(theme["surface"])
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(theme["axis"])
    ax.tick_params(colors=theme["muted"], length=0, labelsize=9)
    ax.grid(axis="y", color=theme["grid"], linewidth=0.6)
    ax.set_axisbelow(True)
    fig.text(0.02, 0.965, title, color=theme["ink"], fontsize=13, fontweight="bold", va="top")
    fig.text(0.02, 0.965 - 0.32 / height, subtitle, color=theme["muted"], fontsize=9.5, va="top")
    fig.subplots_adjust(left=0.065, right=0.975, bottom=0.32 / height, top=1 - 0.95 / height)
    return fig, ax


def draw_volatility(rows: list[tuple], theme: dict, path: Path) -> None:
    fig, ax = _figure(theme, "How nervous each market was",
                      "Annualised 20-day volatility of the median company, %", height=4.2)
    colors = {"Spain": theme["blue"], "United States": theme["orange"]}
    for market, color in colors.items():
        days = [(d, v) for d, m, v in rows if m == market]
        ax.plot(*zip(*days, strict=True), color=color, linewidth=1.3, label=market,
                solid_joinstyle="round")
    peak_day, _, peak = max(rows, key=lambda row: row[2])
    ax.annotate(f"{peak_day:%B %Y}: {peak:.0f}%", (peak_day, peak), xytext=(10, -3),
                textcoords="offset points", color=theme["ink"], fontsize=9)
    ax.set_ylim(0, peak * 1.08)
    ax.margins(x=0.01)
    ax.legend(loc="lower right", bbox_to_anchor=(1, 1.01), frameon=False, ncols=2, fontsize=9.5,
              labelcolor=theme["ink"], borderaxespad=0)  # above the plot, clear of the peak
    fig.savefig(path, facecolor=theme["surface"])


def draw_dollar(rows: list[tuple], theme: dict, path: Path) -> None:
    fig, ax = _figure(theme, "What the dollar did to US returns for a euro investor",
                      "Return in euros minus return in dollars, average of the S&P 100 shares, "
                      "percentage points", height=3.8)
    years = [str(year) for year, *_ in rows]
    years[-1] += " so far"
    effects = [effect for *_, effect in rows]
    bars = ax.bar(years, effects, width=0.42,
                  color=[theme["blue"] if e >= 0 else theme["red"] for e in effects])
    ax.bar_label(bars, labels=[f"{e:+.1f}".replace("-", "\u2212") for e in effects],
                 padding=3, color=theme["ink"], fontsize=9)
    ax.axhline(0, color=theme["axis"], linewidth=1)
    ax.spines["bottom"].set_visible(False)
    ax.grid(False)
    ax.set_yticks([])  # every bar carries its number
    ax.margins(y=0.14)
    fig.subplots_adjust(bottom=0.13)
    fig.savefig(path, facecolor=theme["surface"])


def run(settings: Settings, out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    with psycopg.connect(settings.conninfo) as conn:
        for name, query, draw in (("volatility", VOLATILITY, draw_volatility),
                                  ("dollar", DOLLAR, draw_dollar)):
            cur = conn.execute(query)
            rows = [tuple(float(v) if i and not isinstance(v, str) else v
                          for i, v in enumerate(row)) for row in cur.fetchall()]
            if not rows:
                raise RuntimeError(f"report: no data for the {name} chart, run the pipeline first")
            with open(out / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f, lineterminator="\n")
                writer.writerow([col.name for col in cur.description])
                writer.writerows([[round(v, 2) if isinstance(v, float) else v for v in row]
                                  for row in rows])
            for theme_name, theme in THEMES.items():
                draw(rows, theme, out / f"{name}-{theme_name}.png")
    log.info("report: charts and their data written to %s", out)
