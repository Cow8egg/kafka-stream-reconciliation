"""Draw docs/grace.svg from docs/grace.csv. Usage: python3 ci/chart.py [CSV [SVG]]"""

from pathlib import Path
import csv
import sys

WIDTH, LEFT, RIGHT, PLOT = 760, 78, 34, 150
INK, MUTED, GRID, LINE = "#191919", "#666666", "#e6e6e6", "#257de0"


def span(minutes: int) -> str:
    return f"{minutes} min" if minutes < 60 or minutes % 60 else f"{minutes // 60} h"


def panel(
    top: int, title: str, values: list[float], ticks: list[float], notes: dict[int, str]
) -> list[str]:
    """One measure on its own axis. Both panels share the same grace positions."""
    step = (WIDTH - LEFT - RIGHT) / (len(values) - 1)
    points = [
        (LEFT + i * step, top + PLOT * (1 - v / ticks[-1]))
        for i, v in enumerate(values)
    ]
    out = [f'<text x="16" y="{top - 20}" class="t">{title}</text>']
    for tick in ticks:
        y = top + PLOT * (1 - tick / ticks[-1])
        out.append(f'<path d="M{LEFT} {y:.1f}H{WIDTH - RIGHT}" stroke="{GRID}"/>')
        out.append(
            f'<text x="{LEFT - 10}" y="{y + 4:.1f}" class="m e">{tick:,.0f}</text>'
        )
    path = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
    out.append(
        f'<polyline points="{path}" fill="none" stroke="{LINE}" stroke-width="2"/>'
    )
    for i, (x, y) in enumerate(points):
        out.append(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="4" fill="{LINE}" '
            'stroke="#ffffff" stroke-width="2"/>'
        )
        if i in notes:
            # On a rising line the label sits to the left, clear of the next segment.
            steep = i + 1 < len(points) and points[i + 1][1] < y - 20
            out.append(
                f'<text x="{x - 4 * steep:.1f}" y="{y - 12 + 4 * steep:.1f}" '
                f'class="l {"e" if steep else "c"}">{notes[i]}</text>'
            )
    return out


def draw(rows: list[dict[str, str]]) -> str:
    graces = [int(r["grace_minutes"]) for r in rows]
    euros = [
        int(dict(p.split("=") for p in r["wrong_cents"].split("|"))["EUR"]) / 100_000
        for r in rows
    ]
    held = [int(r["peak_postings_held"]) for r in rows]
    marks = [graces.index(n) for n in (5, 60, 180, 720)]
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} 500" role="img" '
        'aria-label="Wrong revenue falls and stream state grows as the grace period gets longer">',
        "<style>text{font:13px system-ui,sans-serif}"
        f".t{{font-weight:600;font-size:15px;fill:{INK}}}.l{{fill:{INK}}}.m{{fill:{MUTED}}}"
        ".c{text-anchor:middle}.e{text-anchor:end}</style>",
        f'<rect width="{WIDTH}" height="500" fill="#ffffff"/>',
    ]
    out += panel(
        52,
        "Hourly EUR revenue the stream got wrong, thousand euros",
        euros,
        [0, 300, 600, 900, 1200],
        {i: f"{euros[i]:,.0f}" for i in marks},
    )
    out += panel(
        276,
        "Postings Flink has to keep open at the peak",
        [float(n) for n in held],
        [0, 10000, 20000, 30000, 40000],
        {i: f"{held[i]:,}" for i in marks},
    )
    step = (WIDTH - LEFT - RIGHT) / (len(rows) - 1)
    for i, grace in enumerate(graces):
        out.append(
            f'<text x="{LEFT + i * step:.1f}" y="450" class="m c">{span(grace)}</text>'
        )
    out.append(
        f'<text x="{(WIDTH + LEFT - RIGHT) / 2}" y="480" class="m c">Grace period after the hour '
        "ends, steps not to scale. One million synthetic postings over 30 days.</text>"
    )
    return "\n".join(out + ["</svg>", ""])


if __name__ == "__main__":
    source = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/grace.csv")
    target = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/grace.svg")
    with source.open(newline="") as file:
        target.write_text(draw(list(csv.DictReader(file))))
