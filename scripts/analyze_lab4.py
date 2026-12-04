import json
import math
import os
import statistics
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT = os.path.join(ROOT, "results", "lab4")
DOCS = os.path.join(ROOT, "docs", "lab4")
R = 5
POLL_MS = 10
FAIL_RATE = 0.15


def load(name):
    p = os.path.join(OUT, name)
    return json.load(open(p, encoding="utf-8")) if os.path.exists(p) else None


def f(x, nd=1):
    if x is None or (isinstance(x, float) and (math.isnan(x) or math.isinf(x))):
        return "-"
    return f"{x:.{nd}f}"


def ms(x, nd=2):
    return "-" if x is None else f"{x * 1000:.{nd}f}"


def md_table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def full_x(d):
    comp = {int(k): v for k, v in d["completions"].items()}
    secs = list(range(d["window"][0], d["window"][1]))
    if len(secs) >= 3:
        med = statistics.median(comp.get(s, 0) for s in secs)
        while len(secs) > 1 and comp.get(secs[-1], 0) < 0.5 * med:
            secs.pop()
        while len(secs) > 1 and comp.get(secs[0], 0) < 0.5 * med:
            secs.pop(0)
    per = [comp.get(s, 0) for s in secs]
    return statistics.fmean(per), (statistics.stdev(per) if len(per) > 1 else 0.0), per


def usl_fit(points):
    u = [n - 1 for n, _ in points]
    v = [n * (n - 1) for n, _ in points]
    y = [n / c - 1 for n, c in points]
    Suu = sum(x * x for x in u)
    Svv = sum(x * x for x in v)
    Suv = sum(a * b for a, b in zip(u, v))
    Suy = sum(a * b for a, b in zip(u, y))
    Svy = sum(a * b for a, b in zip(v, y))
    sums = {"Σu²": Suu, "Σv²": Svv, "Σuv": Suv, "Σuy": Suy, "Σvy": Svy}
    note = ""
    if len(points) >= 2:
        den = Suu * Svv - Suv ** 2
        sigma = (Svv * Suy - Suv * Svy) / den
        kappa = (Suu * Svy - Suv * Suy) / den
        if sigma < 0:
            sigma, kappa = 0.0, max(0.0, Svy / Svv)
            note = "оцінка σ від'ємна, прийнято σ = 0, κ = Σvy / Σv²"
        elif kappa < 0:
            sigma, kappa = max(0.0, Suy / Suu), 0.0
            note = "оцінка κ від'ємна, прийнято κ = 0, σ = Σuy / Σu²"
    elif len(points) == 1:
        sigma, kappa = max(0.0, Suy / Suu), 0.0
        note = "одна точка з W > 1, оцінено тільки σ при κ = 0"
    else:
        return None, None, sums, "немає точок"
    return sigma, kappa, sums, note


def usl_x(lam, sigma, kappa, n):
    return lam * n / (1 + sigma * (n - 1) + kappa * n * (n - 1))


def plt_mod():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"figure.dpi": 110, "font.size": 9, "axes.grid": True, "grid.alpha": 0.3,
                         "axes.spines.top": False, "axes.spines.right": False})
    return plt


def plot_usl(xs, lam, sigma, kappa, path):
    plt = plt_mod()
    fig, ax = plt.subplots(figsize=(8, 5))
    grid = [i / 10 for i in range(10, 81)]
    ax.plot(grid, [lam * g for g in grid], "--", color="#888", label="λW")
    if sigma is not None:
        ax.plot(grid, [usl_x(lam, sigma, kappa, g) for g in grid], color="#d62728",
                label=f"закон: σ = {sigma:.4f}, κ = {kappa:.5f}")
    ws = sorted(xs)
    ax.errorbar(ws, [xs[w][0] for w in ws], yerr=[xs[w][1] for w in ws], fmt="o", color="#1f77b4",
                capsize=4, label="виміряне X(W)")
    for w in ws:
        ax.annotate(f"{xs[w][0]:.1f}", (w, xs[w][0]), textcoords="offset points", xytext=(6, -12), fontsize=8)
    ax.set_xlabel("W, воркерів")
    ax.set_ylabel("X(W), задач/с")
    ax.set_title("Пропускна здатність пулу воркерів")
    ax.set_xlim(0.5, 8.5)
    ax.set_ylim(0, None)
    ax.legend()
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_little(items, path):
    plt = plt_mod()
    fig, ax = plt.subplots(len(items), 1, figsize=(10, 3.6 * len(items)), squeeze=False)
    for i, (label, d) in enumerate(items):
        rows = d["samples"]
        if not rows:
            continue
        t0 = d["t_first"]
        a = ax[i][0]
        a.plot([r["db"] - t0 for r in rows], [r["queued"] for r in rows], color="#1f77b4", label="queued")
        a.plot([r["db"] - t0 for r in rows], [r["running"] for r in rows], color="#ff7f0e", label="running")
        a.axvspan(d["t_last"] - 120 - t0, d["t_last"] - t0, color="#2ca02c", alpha=0.08, label="вікно 120 с")
        a.axvline(d["t_last"] - t0, color="#888", ls="--", lw=0.8)
        a.set_title(f"{label}: задана інтенсивність {d['rate']:.1f} задач/с")
        a.set_xlabel("час від першої створеної задачі, с")
        a.set_ylabel("задач")
        a.legend(loc="upper left")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_fail(d, path, xr):
    plt = plt_mod()
    fig, ax = plt.subplots(2, 1, figsize=(11, 7), sharex=True)
    t0 = d["db_t0"]
    for key, color in (("tasks_queued", "#1f77b4"), ("tasks_running", "#ff7f0e")):
        pts = d["series"].get(key, [])
        ax[0].step([float(t) - t0 for t, _ in pts], [float(v) for _, v in pts], where="post", color=color, label=key)
    ax[0].set_ylabel("задач")
    ax[0].set_title(f"FAIL_RATE = {d['fail_rate']}, задана інтенсивність {d['rate']:.1f} задач/с, R = {R}")
    comp = {int(k): v for k, v in d["completions"].items()}
    t_end = d.get("db_run_end", d["db_t1"])
    secs = list(range(int(t0), int(t_end) + 1))
    ax[1].bar([s - t0 for s in secs], [comp.get(s, 0) for s in secs], width=1.0, color="#2ca02c",
              label="завершено задач за секунду")
    ax[1].axhline(xr, color="#888", ls="--", lw=1, label=f"X(R) без падінь = {xr:.1f}")
    ax[1].set_ylabel("задач/с")
    ax[1].set_xlabel("час від початку прогону, с")
    for a in ax:
        a.axvline(d["db_delete"] - t0, color="#d62728", lw=1.5, ls="--", label="kubectl delete pod --force")
        a.axvline(d["db_end_create"] - t0, color="#555", lw=0.8, ls=":")
        a.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def main():
    os.makedirs(DOCS, exist_ok=True)
    sec = []

    info = load("cluster_info.json")
    if info:
        sec.append("## Docker\n\n" + md_table(["Параметр", "Значення"], [
            ["CPU", info["docker_ncpu"]], ["Пам'ять", f"{info['docker_mem_gib']} ГіБ"],
            ["Docker Engine", info["docker_server_version"]]]))

    t20 = load("t20.json")
    if t20:
        sec.append("## Крок 2. 20 задач на одному воркері\n\n" + md_table(["Величина", "Значення"], [
            ["задач виконано", t20["tasks"]],
            ["отримання запису через HTTP, середнє, мс", ms(t20["fetch_mean_s"])],
            ["обробка зрізу t_cpu, середнє, мс", f"{ms(t20['process_mean_s'])} ± {ms(t20['process_std_s'])}"],
            ["запис результату, середнє, мс", ms(t20["store_mean_s"])],
            ["t_io = отримання + запис, мс", ms(t20["t_io_s"])],
            ["1 / (t_io + t_cpu + T_poll / 2), задач/с", f(t20["x1_estimate"], 2)]]))

    rows = []
    for name, label in (("naive_poll10", "наївне, T_poll = 10 мс"), ("naive_poll1", "наївне, T_poll = 1 мс"),
                        ("lock_skip", "FOR UPDATE SKIP LOCKED, 1 мс"), ("lock_forupdate", "FOR UPDATE, 1 мс")):
        d = load(f"{name}.json")
        if not d:
            continue
        pr = d["prom"]
        rows.append([label, d["tasks"], d["results_rows"], d["dup_results"], f(d["D_results"], 3),
                     d["dup_logs"], f(d["D_logs"], 3), d["multi_claim_logs"], ms(pr.get("claim_p99_s")),
                     f(pr.get("claims_empty"), 0), d["lock_waits_max"], d["locks_not_granted_max"]])
    if rows:
        sec.append("## Кроки 3-4. Дублювання і блокування\n\n" + md_table(
            ["Захоплення", "Задач n", "Рядків результатів", "n_dup за результатами", "D за результатами",
             "n_dup за журналами", "D за журналами", "Задач, захоплених кількома", "p99 захоплення, мс",
             "Порожніх захоплень", "Lock у pg_stat_activity, макс.", "pg_locks granted=false, макс."], rows))
        ex = load("naive_poll1.json")
        if ex and ex["dup_examples"]:
            sec.append("Приклади дублів, T_poll = 1 мс:\n\n" + md_table(
                ["task_id", "результатів", "воркери"],
                [[e["task_id"], e["n"], ", ".join(w.split("-")[-1] for w in e["workers"])] for e in ex["dup_examples"][:8]]))

    lease = load("lease.json")
    if lease:
        b = lease["before"][0] if lease["before"] else {}
        a = lease["after"][0] if lease["after"] else {}
        res = lease["results"]
        sec.append("## Крок 5. Lease, heartbeat, fencing token\n\n" + md_table(["Величина", "Значення"], [
            ["зупинений воркер", lease["victim"]],
            ["задача в обробці на момент зупинки", b.get("id")],
            ["attempts / token до", f"{b.get('attempts')} / {b.get('token')}"],
            ["attempts / token після", f"{a.get('attempts')} / {a.get('token')}"],
            ["статус після", a.get("status")],
            ["воркер, що завершив", ", ".join(r["worker_id"] for r in res) or "-"],
            ["рядків у task_results", len(res)],
            ["тривалість зупинки, с", f(lease["stopped_seconds"])],
            ["події", "; ".join(f"{e['event']} {e.get('worker_id') or ''} token {e['token']} {e['at']}" for e in lease["events"])],
        ]) + "\n\nРядки журналу зупиненого воркера:\n\n```\n" +
            "\n".join(json.dumps(e, ensure_ascii=False) for e in lease["lost_lines"]) + "\n```")

    xs = {}
    rows = []
    t_est = t20["x1_estimate"] if t20 else None
    for w in (1, 2, R):
        d = load(f"scale_W{w}_b1.json")
        if not d:
            continue
        x, xstd, per = full_x(d)
        xs[w] = (x, xstd)
        pr, pw = d["prom"], d.get("prom_window") or {}
        rows.append([w, f(x, 2), f(xstd, 2), len(per), f(d["X_overall"], 2),
                     f(d["drain_seconds"], 1), ms(pr.get("claim_p99_s")),
                     f(pw.get("db_tps") or pr.get("db_tps"), 0), f(pw.get("db_cpu_cores") or pr.get("db_cpu_cores"), 3),
                     f(statistics.fmean(pr["worker_cpu_cores"].values()), 3) if pr.get("worker_cpu_cores") else "-"])
    if rows:
        text = md_table(["W", "X(W), задач/с", "Розкид", "Секунд у вікні", "X за весь прогін", "Час спорожнення, с",
                         "p99 захоплення, мс", "Транзакцій бази за секунду", "CPU пода бази, ядер",
                         "CPU воркера, ядер"], rows)
        if 1 in xs and t_est:
            text += f"\n\nX(1) = {xs[1][0]:.2f} задач/с, 1 / (t_io + t_cpu + T_poll / 2) = {t_est:.2f} задач/с."
        if 1 in xs:
            lam = xs[1][0]
            pts = [(w, xs[w][0] / lam) for w in sorted(xs) if w > 1]
            sigma, kappa, sums, note = usl_fit(pts)
            crow = [[w, f"{xs[w][0] / lam:.3f}", f"{w / (xs[w][0] / lam) - 1:.4f}",
                     f(usl_x(lam, sigma, kappa, w), 2) if sigma is not None else "-"] for w in sorted(xs)]
            text += "\n\n" + md_table(["W", "C(W)", "y(W)", "X(W) за законом"], crow)
            text += "\n\nСуми: " + ", ".join(f"{k} = {v:.4f}" for k, v in sums.items()) + "."
            if sigma is not None:
                text += f"\n\nσ = {sigma:.5f}, κ = {kappa:.6f}" + (f", {note}" if note else "") + "."
                if kappa > 0 and sigma < 1:
                    wst = math.sqrt((1 - sigma) / kappa)
                    text += f"\n\nW* = √((1 − σ) / κ) = {wst:.2f}, X(W*) = {usl_x(lam, sigma, kappa, wst):.2f} задач/с."
                elif sigma > 0:
                    text += f"\n\nκ = 0, максимуму немає, X(W) наближається до λ/σ = {lam / sigma:.1f} задач/с."
                else:
                    text += "\n\nσ = κ = 0, максимуму немає."
            plot_usl(xs, lam, sigma, kappa, os.path.join(DOCS, "x_w.png"))
            print("[analyze] docs/lab4/x_w.png")
        sec.append("## Крок 6. Пропускна здатність пулу\n\n" + text)

    l7, l13 = load("little_0.7.json"), load("little_1.3.json")
    if l7:
        sec.append("## Крок 7. Закон Літтла\n\n" + md_table(["Величина", "0.7 · X(R)"], [
            ["X(R), за яким задано інтенсивність, задач/с", f(l7["X_R"], 2)],
            ["задана інтенсивність", f(l7["rate"], 2)],
            ["частка від X(R) за повними секундами", f(l7["rate"] / xs[R][0], 2) if R in xs else "-"],
            ["λ за останні 120 с", f(l7["lambda"], 3)], ["W_q, мс", ms(l7["W_q"])],
            ["λ · W_q", f(l7["lambda_x_Wq"], 4)],
            ["L_q, середнє tasks_queued з Prometheus", f(l7["L_q_prom"], 4)],
            ["розбіжність з L_q Prometheus, %", f(l7["diff_pct_prom"], 1)],
            ["L_q, середнє за опитуванням бази кожну секунду", f(l7["L_q_sampled"], 4)],
            ["розбіжність з L_q за опитуванням, %", f(l7["diff_pct_sampled"], 1)]]))
    if l13:
        sec.append(md_table(["Величина", "1.3 · X(R)"], [
            ["задана інтенсивність", f(l13["rate"], 2)],
            ["частка від X(R) за повними секундами", f(l13["rate"] / xs[R][0], 2) if R in xs else "-"],
            ["створено задач", l13["created"]],
            ["довжина черги в кінці прогону", l13["queue_at_end"]],
            ["W_q перших 100 задач, мс", ms(l13["W_q_first100"])],
            ["W_q останніх 100 задач, мс", ms(l13["W_q_last100"])]]))
    if l7 or l13:
        plot_little([(k, d) for k, d in (("0.7 · X(R)", l7), ("1.3 · X(R)", l13)) if d],
                    os.path.join(DOCS, "little_queue.png"))
        print("[analyze] docs/lab4/little_queue.png")

    rows = []
    for name in ("sigterm_b1", "sigterm_b10", "sigterm_b1_x1.3", "sigterm_b10_x1.3"):
        d = load(f"{name}.json")
        if not d:
            continue
        codes = [str((v or {}).get("exitCode")) for v in d["exit_codes"].values()]
        rows.append([d["batch"], d.get("factor", 0.7), f(d["rate"], 1), ", ".join(codes),
                     d["returned_count"], d["returned_by_logs"], d["failed"], d["multi_results"], d["multi_done_logs"],
                     d["attempts_gt1"]])
    if rows:
        sec.append("## Крок 8 і Д4. Коректна зупинка\n\n" + md_table(
            ["b", "Навантаження, · X(R)", "Задач/с", "Коди завершення", "Повернуто в чергу (task_events)",
             "Повернуто за журналами", "failed", "Задач з >1 результатом", "Задач з >1 done у журналах",
             "attempts > 1"], rows))

    d4 = []
    for b in (1, 10):
        d = load(f"scale_W{R}_b{b}.json")
        s7 = load(f"sigterm_b{b}.json")
        s13 = load(f"sigterm_b{b}_x1.3.json")
        if d:
            x, xstd, _ = full_x(d)
            d4.append([b, f(x, 2), f(xstd, 2), ms(d["prom"].get("claim_p99_s")),
                       ms(d["prom"].get("claim_p50_s")), f(d["prom"].get("claims_empty"), 0),
                       s7["returned_count"] if s7 else "-", s13["returned_count"] if s13 else "-"])
    if d4:
        sec.append("## Д4. Захоплення пакетом\n\n" + md_table(
            ["b", "X(R), задач/с", "Розкид", "p99 захоплення, мс", "p50 захоплення, мс", "Порожніх захоплень",
             "Повернуто після SIGTERM, 0.7 · X(R)", "Повернуто після SIGTERM, 1.3 · X(R)"], d4))

    fl = load("fail.json")
    if fl:
        total = fl["total_tasks"]
        dist = {}
        for r in fl["attempts_dist"]:
            dist.setdefault(r["attempts"], {})[r["status"]] = r["n"]
        drows = [[k, v.get("done", 0), v.get("failed", 0), f(sum(v.values()) / total * 100, 2)] for k, v in sorted(dist.items())]
        run_end = fl["at_run_end"]["counts"]
        text = md_table(["Величина", "Значення"], [
            ["FAIL_RATE", fl["fail_rate"]], ["задана інтенсивність, задач/с", f(fl["rate"], 2)],
            ["створено задач", total], ["перезапусків контейнерів worker", fl["restarts_total"]],
            ["частка задач з attempts > 1", f"{fl['share_attempts_gt1']:.4f} (f = {fl['fail_rate']})"],
            ["частка failed", f"{fl['share_failed']:.5f} (f³ = {fl['fail_rate'] ** 3:.5f})"],
            ["задач з більше ніж одним результатом", fl["multi_results"]],
            ["X у прогоні, задач/с", f"{f(fl['X_run'], 2)} ± {f(fl['X_run_std'], 2)}"],
            ["X(R) без падінь, задач/с", f(xs.get(R, (fl["X_R"],))[0], 2)],
            ["стан на кінець прогону", ", ".join(f"{k} {v}" for k, v in run_end.items())],
            ["черга спорожніла з FAIL_RATE", "так" if fl["drained"] else "ні, дообробка з FAIL_RATE = 0"]])
        text += "\n\nРозподіл задач за attempts після дообробки:\n\n" + md_table(["attempts", "done", "failed", "частка, %"], drows)
        er = {}
        for r in fl["at_run_end"].get("attempts_dist", []):
            er.setdefault(r["attempts"], {})[r["status"]] = r["n"]
        taken = sum(sum(v.values()) for k, v in er.items() if k > 0)
        if taken:
            erows = [[k, v.get("done", 0), v.get("queued", 0), v.get("running", 0), v.get("failed", 0),
                      f(sum(v.values()) / taken * 100, 1)] for k, v in sorted(er.items()) if k > 0]
            gt1 = sum(sum(v.values()) for k, v in er.items() if k > 1)
            eq3 = sum(sum(v.values()) for k, v in er.items() if k >= 3)
            text += (f"\n\nРозподіл на кінець прогону серед {taken} задач, які хоч раз захоплювались:\n\n"
                     + md_table(["attempts", "done", "queued", "running", "failed", "частка, %"], erows)
                     + f"\n\nattempts > 1: {gt1 / taken:.3f} (f = {fl['fail_rate']}), "
                       f"attempts = 3: {eq3 / taken:.3f} (f² = {fl['fail_rate'] ** 2:.4f}).")
        srows = []
        for t in fl["scenario_tasks_after"]:
            rq = fl["requeue"].get(str(t["id"]), {})
            before = next((b for b in fl["victim_tasks_before"] if b["id"] == t["id"]), {})
            srows.append([t["id"], f"{before.get('attempts')} / {before.get('token')}",
                          f(rq.get("after_delete_s"), 1), rq.get("event", "-"), t["status"],
                          f"{t['attempts']} / {t['token']}", t["completed_by"] or "-", t["results"]])
        text += (f"\n\nФ1: `kubectl delete pod {fl['victim']} --grace-period=0 --force`\n\n" + md_table(
            ["task_id", "attempts / token до", "Від видалення до повернення в чергу, с", "Подія", "Статус",
             "attempts / token після", "Завершив", "Результатів"], srows))
        text += "\n\n```\n" + fl["pods_text"].rstrip() + "\n```"
        sec.append("## Крок 9. FAIL_RATE і сценарій Ф1\n\n" + text)
        plot_fail(fl, os.path.join(DOCS, "fail_run.png"), xs.get(R, (fl["X_R"],))[0])
        print("[analyze] docs/lab4/fail_run.png")

    text = "# Зведення ЛР4\n\n" + "\n\n".join(sec) + "\n"
    with open(os.path.join(OUT, "summary.md"), "w", encoding="utf-8") as fh:
        fh.write(text)
    print("[analyze] results/lab4/summary.md")


if __name__ == "__main__":
    sys.exit(main())
