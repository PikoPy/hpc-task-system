#!/usr/bin/env python3
"""Сводный отчёт по JSON-отчётам cmd/bench: таблицы (summary.md) и графики.

  python3 bench/analyze.py results/final/raw --out results/final

Серии определяются по метке прогона (её задаёт run_bench.py):
  _mix    — масштабирование, набор задач статьи (ECT, RabbitMQ, Kafka)
  _mixll  — то же для старого балансировщика Least-Loaded
  _het    — узлы разной мощности
  _hetw1  — разная мощность, но в конфигурации все веса = 1 (модуль должен
            выучить скорости сам)
  _hetll  — разная мощность, Least-Loaded
  _light  — масштабирование, много лёгких задач (нагрузка на транспорт)

Метрики прогона:
  total_s     — полный цикл «отправка → вычисление → ответ» всех задач;
  send_s      — только отправка всех задач;
  lat p50/p95 — задержка одной задачи от отправки до ответа;
  efficiency  — эффективность распределения: нижняя граница времени (вся работа
                в CPU-секундах / суммарная мощность узлов, но не меньше самой
                длинной задачи на самом быстром узле) / фактическое время.
                100 % — лучше не может никакой балансировщик.
"""

import argparse
import collections
import glob
import json
import os
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

VARIANTS = {
    ("module", "ect"): ("Модуль (ECT)", "#2a6fdb", "o-"),
    ("module", "least-loaded"): ("Модуль (Least-Loaded, из статьи)", "#8fb3ee", "s--"),
    ("module", "ect-w1"): ("Модуль (ECT, все веса = 1)", "#1b3f80", "^-"),
    ("rabbitmq", ""): ("RabbitMQ", "#e8743b", "o-"),
    ("kafka", ""): ("Apache Kafka", "#19a979", "o-"),
}
ORDER = list(VARIANTS)


def load(raw_dirs):
    rows = []
    for d in raw_dirs:
        for f in sorted(glob.glob(os.path.join(d, "*.json")) if os.path.isdir(d) else [d]):
            with open(f) as fh:
                rows.append(metrics(json.load(fh)))
    return rows


def metrics(rep):
    parts = rep["label"].split("_")
    tag = parts[1] if len(parts) > 1 else ""
    bal = (rep.get("balancer") or "").split("+")[0] if rep["system"] == "module" else ""
    if bal.startswith("least-loaded"):
        bal = "least-loaded"
    if tag == "hetw1" and bal == "ect":
        bal = "ect-w1"
    res = [r for r in rep.get("results") or [] if r["done_ns"] and r["status"] == 0]
    nodes = {n["name"]: n["cpu"] for n in rep.get("nodes", [])}
    lat = sorted((r["done_ns"] - r["sent_ns"]) / 1e6 for r in res)
    busy = collections.defaultdict(float)
    count = collections.Counter()
    for r in res:
        busy[r["node"]] += r["compute_ms"] / 1000
        count[r["node"]] += 1
    cpu = lambda n: nodes.get(n) or 1  # noqa: E731  (узел без квоты = 1)
    work = sum(r["compute_ms"] / 1000 * cpu(r["node"]) for r in res)
    total_cpu = sum(cpu(n) for n in nodes) or 1
    fastest = max((cpu(n) for n in nodes), default=1)
    longest = max((r["compute_ms"] / 1000 * cpu(r["node"]) for r in res), default=0) / fastest
    lower = max(work / total_cpu, longest)
    total = rep["total_s"] or 0
    return {
        "variant": (rep["system"], bal), "tag": tag, "label": rep["label"],
        "nodes": len(nodes), "cpus": tuple(sorted(nodes.values())),
        "tasks": rep["tasks"], "ok": rep["succeeded"],
        "send_s": rep["send_s"], "total_s": total,
        "throughput": rep["succeeded"] / total if total else 0,
        "p50": lat[len(lat) // 2] if lat else 0,
        "p95": lat[max(0, int(len(lat) * 0.95) - 1)] if lat else 0,
        "efficiency": lower / total if total else 0,
        "per_node": {n: {"cpu": c, "tasks": count.get(n, 0), "busy_s": busy.get(n, 0.0)}
                     for n, c in nodes.items()},
    }


def avg(rs, key):
    return statistics.mean(r[key] for r in rs)


def spread(rs, key):
    return statistics.stdev(r[key] for r in rs) if len(rs) > 1 else 0.0


def by(rows, keyf):
    g = collections.defaultdict(list)
    for r in rows:
        g[keyf(r)].append(r)
    return g


def name(v):
    return VARIANTS.get(v, (f"{v[0]} {v[1]}", "#777", "o-"))[0]


# ------------------------------------------------------------------ графики

def chart_scaling(rows, path, title, third="efficiency"):
    g = by(rows, lambda r: r["variant"])
    xs_all = sorted({r["nodes"] for r in rows})
    fig, axes = plt.subplots(1, 3, figsize=(16, 4.4))
    for v in [v for v in ORDER if v in g]:
        label, color, style = VARIANTS[v]
        gn = by(g[v], lambda r: r["nodes"])
        xs = sorted(gn)
        t = [avg(gn[x], "total_s") for x in xs]
        err = [spread(gn[x], "total_s") for x in xs]
        axes[0].errorbar(xs, t, yerr=err, fmt=style, color=color, label=label, capsize=3)
        axes[1].plot(xs, [t[0] / v_ for v_ in t], style, color=color, label=label)
        if third == "efficiency":
            axes[2].plot(xs, [avg(gn[x], "efficiency") * 100 for x in xs], style, color=color, label=label)
        else:
            axes[2].plot(xs, [avg(gn[x], "throughput") for x in xs], style, color=color, label=label)
    axes[1].plot(xs_all, [x / xs_all[0] for x in xs_all], ":", color="#999", label="Идеальное")
    third_title, third_unit = (("Эффективность распределения", "%") if third == "efficiency"
                               else ("Пропускная способность", "задач/с"))
    for ax, t, yl in zip(axes, ["Полный цикл (меньше — лучше)", "Ускорение относительно 1 узла",
                                third_title], ["с", "раз", third_unit]):
        ax.set_title(t)
        ax.set_xlabel("Число вычислительных узлов")
        ax.set_ylabel(yl)
        ax.set_xscale("log", base=2)
        ax.set_xticks(xs_all, [str(x) for x in xs_all])
        ax.grid(alpha=0.3)
    if third == "efficiency":
        axes[2].set_ylim(0, 105)
    axes[0].legend(fontsize=8)
    fig.suptitle(title)
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def chart_hetero(rows, path):
    g = by(rows, lambda r: r["variant"])
    vs = [v for v in ORDER if v in g]
    fig, axes = plt.subplots(1, len(vs), figsize=(3.9 * len(vs), 4.2), sharey=True, squeeze=False)
    for ax, v in zip(axes[0], vs):
        label, color, _ = VARIANTS[v]
        rs = g[v]
        nodes = sorted(rs[0]["per_node"], key=lambda n: rs[0]["per_node"][n]["cpu"])
        busy = [statistics.mean(r["per_node"][n]["busy_s"] for r in rs) for n in nodes]
        tasks = [statistics.mean(r["per_node"][n]["tasks"] for r in rs) for n in nodes]
        total = avg(rs, "total_s")
        ax.bar([f"{rs[0]['per_node'][n]['cpu']:g} CPU" for n in nodes], busy, color=color)
        ax.axhline(total, color="#c00", ls="--", lw=1, label=f"полный цикл {total:.2f} с")
        for i, (b, t) in enumerate(zip(busy, tasks)):
            ax.text(i, b, f"{t:.0f} зад.", ha="center", va="bottom", fontsize=8)
        ax.set_title(f"{label}\nэффективность {avg(rs, 'efficiency') * 100:.0f} %", fontsize=10)
        ax.set_xlabel("мощность узла")
        ax.legend(fontsize=8, loc="upper left")
        ax.grid(axis="y", alpha=0.3)
    axes[0][0].set_ylabel("время вычислений на узле, с")
    fig.suptitle("Узлы разной мощности: занятость узлов и полный цикл")
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


def chart_send(rows, path):
    g = by(rows, lambda r: (r["variant"][0], r["tasks"]))
    systems = [s for s in ("module", "rabbitmq", "kafka") if any(k[0] == s for k in g)]
    sizes = sorted({k[1] for k in g})
    fig, ax = plt.subplots(figsize=(7, 4))
    w = 0.8 / len(systems)
    for i, s in enumerate(systems):
        vals = [statistics.median(r["send_s"] for r in g[(s, n)]) * 1000 if (s, n) in g else 0 for n in sizes]
        label, color, _ = VARIANTS[(s, "ect") if s == "module" else (s, "")]
        xs = [j + i * w for j in range(len(sizes))]
        ax.bar(xs, vals, w, color=color, label=label.split(" (")[0])
        for x, v in zip(xs, vals):
            ax.text(x, v, f"{v:.2f}", ha="center", va="bottom", fontsize=7)
    ax.set_xticks([j + w * (len(systems) - 1) / 2 for j in range(len(sizes))], [f"{n} задач" for n in sizes])
    ax.set_ylabel("мс")
    ax.set_title("Только отправка задач, медиана (меньше — лучше)")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


# ------------------------------------------------------------------ таблицы

def table(rows, with_nodes=True, with_eff=True):
    head = "| Система | Узлов | Успешно | Отправка (медиана), мс | Полный цикл, с | Задач/с | p50, мс | p95, мс |" + (" Эффективность |" if with_eff else "")
    lines = [head, "|---" * (head.count("|") - 1) + "|"]
    g = by(rows, lambda r: (r["nodes"] if with_nodes else 0, ORDER.index(r["variant"]) if r["variant"] in ORDER else 99, r["variant"]))
    for (n, _, v), rs in sorted(g.items()):
        lines.append(
            f"| {name(v)} | {rs[0]['nodes']} | {sum(r['ok'] for r in rs)}/{sum(r['tasks'] for r in rs)} "
            f"| {statistics.median(r['send_s'] for r in rs) * 1000:.3f} | {avg(rs, 'total_s'):.2f} ± {spread(rs, 'total_s'):.2f} "
            f"| {avg(rs, 'throughput'):.1f} | {avg(rs, 'p50'):.0f} | {avg(rs, 'p95'):.0f} |"
            + (f" {avg(rs, 'efficiency') * 100:.0f} % |" if with_eff else ""))
    return "\n".join(lines)


def node_table(rows):
    g = by(rows, lambda r: r["variant"])
    nodes = sorted(rows[0]["per_node"], key=lambda n: rows[0]["per_node"][n]["cpu"])
    head = "| Система | " + " | ".join(f"{rows[0]['per_node'][n]['cpu']:g} CPU: задач / с" for n in nodes) + " | Полный цикл, с |"
    lines = [head, "|---" * (len(nodes) + 2) + "|"]
    for v in [v for v in ORDER if v in g]:
        rs = g[v]
        cells = [f"{statistics.mean(r['per_node'][n]['tasks'] for r in rs):.1f} / "
                 f"{statistics.mean(r['per_node'][n]['busy_s'] for r in rs):.2f}" for n in nodes]
        lines.append(f"| {name(v)} | " + " | ".join(cells) + f" | {avg(rs, 'total_s'):.2f} ± {spread(rs, 'total_s'):.2f} |")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("raw", nargs="+")
    ap.add_argument("--out", default="results")
    a = ap.parse_args()
    rows = load(a.raw)
    os.makedirs(a.out, exist_ok=True)
    tags = by(rows, lambda r: r["tag"])
    md = ["# Результаты сравнительного тестирования", ""]

    mix = tags.get("mix", []) + tags.get("mixll", [])
    if mix:
        chart_scaling(mix, os.path.join(a.out, "scaling_mixed.png"),
                      "Набор задач статьи (8 регрессий, 3 ETL, 3 бустинга) × повторы")
        md += ["## Масштабирование: набор задач статьи", "", "![](scaling_mixed.png)", "", table(mix), ""]
    light = tags.get("light", [])
    if light:
        chart_scaling(light, os.path.join(a.out, "scaling_light.png"),
                      f"Лёгкие задачи (линейная регрессия) × {light[0]['tasks']}", third="throughput")
        md += ["## Масштабирование: много лёгких задач", "", "![](scaling_light.png)", "",
               "Здесь задачи по ~10 мс и важны накладные расходы транспорта, поэтому смотреть "
               "нужно на полный цикл и задачи/с; «эффективность» для этого сценария не показательна.", "",
               table(light, with_eff=False), ""]
    het = tags.get("het", []) + tags.get("hetw1", []) + tags.get("hetll", [])
    if het:
        chart_hetero(het, os.path.join(a.out, "hetero.png"))
        md += ["## Узлы разной мощности", "", "![](hetero.png)", "",
               "Задач / секунд вычислений на каждом узле (среднее по прогонам):", "",
               node_table(het), "", table(het, with_nodes=False), ""]
    send_rows = [r for r in mix + light if r["variant"] in (("module", "ect"), ("rabbitmq", ""), ("kafka", ""))]
    if send_rows:
        chart_send(send_rows, os.path.join(a.out, "send.png"))
        md += ["## Только отправка", "", "![](send.png)", ""]
    with open(os.path.join(a.out, "summary.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(md))
    print("\n".join(md))


if __name__ == "__main__":
    main()
