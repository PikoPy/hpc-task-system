#!/usr/bin/env python3
"""Оркестратор сравнительного тестирования (Linux).

Для каждой системы (module / rabbitmq / kafka) и каждой конфигурации узлов:
  1. запускает N вычислительных узлов worker.py, каждый в своей cgroup с
     квотой CPU — так узел получает фиксированную «мощность»;
  2. для модуля пишет конфигурацию и запускает диспетчер;
  3. запускает cmd/bench и сохраняет JSON-отчёт;
  4. останавливает всё.

RabbitMQ и Kafka должны быть уже запущены (см. README).

Примеры:
  # масштабирование: 1, 2, 4, 8 одинаковых узлов по 0.2 CPU
  sudo python3 bench/run_bench.py --nodes 1,2,4,8 --cpu 0.2
  # неоднородные узлы: мощности 0.1, 0.2, 0.4, 0.8 CPU
  sudo python3 bench/run_bench.py --hetero 0.1,0.2,0.4,0.8
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CG_ROOT = "/sys/fs/cgroup/cpu/hpcbench"          # cgroup v1
CG2_ROOT = "/sys/fs/cgroup/hpcbench"             # cgroup v2
PERIOD_US = 100_000


_cg2_ready = False


def _prepare_cgroup_v2():
    """cgroup v2 (Docker Desktop, современные дистрибутивы): включает
    контроллер cpu для дочерних групп. По правилу v2 в группе с процессами
    нельзя включать контроллеры для потомков, поэтому процессы корня
    контейнера сначала переносятся в дочернюю группу hpc-init."""
    global _cg2_ready
    if _cg2_ready:
        return
    root = "/sys/fs/cgroup"
    with open(os.path.join(root, "cgroup.controllers")) as f:
        if "cpu" not in f.read().split():
            raise RuntimeError("контроллер cpu недоступен (контейнеру нужен privileged)")
    with open(os.path.join(root, "cgroup.subtree_control")) as f:
        enabled = "cpu" in f.read().split()
    if not enabled:
        init = os.path.join(root, "hpc-init")
        os.makedirs(init, exist_ok=True)
        with open(os.path.join(root, "cgroup.procs")) as f:
            pids = f.read().split()
        for pid in pids:
            try:
                with open(os.path.join(init, "cgroup.procs"), "w") as f:
                    f.write(pid)
            except OSError:
                pass
        with open(os.path.join(root, "cgroup.subtree_control"), "w") as f:
            f.write("+cpu")
    os.makedirs(CG2_ROOT, exist_ok=True)
    with open(os.path.join(CG2_ROOT, "cgroup.subtree_control"), "w") as f:
        f.write("+cpu")
    _cg2_ready = True


def cgroup_for(name, cpu):
    """Создаёт cgroup с квотой cpu (доля ядра). Возвращает путь к cgroup.procs."""
    if os.path.isdir("/sys/fs/cgroup/cpu"):  # cgroup v1
        path = os.path.join(CG_ROOT, name)
        os.makedirs(path, exist_ok=True)
        with open(os.path.join(path, "cpu.cfs_period_us"), "w") as f:
            f.write(str(PERIOD_US))
        with open(os.path.join(path, "cpu.cfs_quota_us"), "w") as f:
            f.write(str(int(cpu * PERIOD_US)))
    else:  # cgroup v2
        _prepare_cgroup_v2()
        path = os.path.join(CG2_ROOT, name)
        os.makedirs(path, exist_ok=True)
        with open(os.path.join(path, "cpu.max"), "w") as f:
            f.write(f"{int(cpu * PERIOD_US)} {PERIOD_US}")
    return os.path.join(path, "cgroup.procs")


class Procs:
    def __init__(self, logdir):
        self.items = []
        self.logdir = logdir

    def start(self, name, cmd, cgroup_procs=None, env=None):
        log = open(os.path.join(self.logdir, f"{name}.log"), "w")
        if cgroup_procs:
            # Процесс сам переносит себя в cgroup до exec, потомки наследуют её.
            cmd = ["sh", "-c", f'echo $$ > "{cgroup_procs}" && exec "$0" "$@"'] + cmd
        p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT,
                             env={**os.environ, **(env or {})}, start_new_session=True)
        self.items.append((name, p, log))
        return p

    def wait_log(self, name, text, timeout=180):
        path = os.path.join(self.logdir, f"{name}.log")
        end = time.time() + timeout
        while time.time() < end:
            with open(path, encoding="utf-8", errors="replace") as f:
                if text in f.read():
                    return
            time.sleep(0.2)
        raise TimeoutError(f"{name}: не дождались «{text}»")

    def stop(self):
        for _, p, _ in self.items:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        for _, p, log in self.items:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
            log.close()
        self.items = []


def run_config(system, cpus, args, label, outdir, weights=None):
    """Один прогон: система + набор узлов с квотами cpus."""
    logdir = tempfile.mkdtemp(prefix=f"{system}-{label}-", dir=args.logs)
    procs = Procs(logdir)
    try:
        transport = {"module": "tcp", "rabbitmq": "rabbitmq", "kafka": "kafka"}[system]
        topic = f"hpc.tasks.{label}"  # свой топик на прогон: без задач прошлых прогонов
        if system == "kafka":
            subprocess.run([args.bench, "-system", "kafka", "-addr", args.kafka, "-kafka-topic", topic,
                            "-kafka-setup", "-partitions", str(len(cpus))], check=True, cwd=ROOT)
        workers = []
        for i, cpu in enumerate(cpus):
            name = f"node{i + 1}"
            port = 9101 + i
            cg = cgroup_for(name, cpu) if cpu > 0 else None
            cmd = [sys.executable, "worker/worker.py", "--transport", transport,
                   "--port", str(port), "--threads", str(args.threads), "--name", name,
                   "--amqp", args.amqp, "--kafka", args.kafka,
                   "--kafka-group", f"hpc-{label}", "--kafka-topic", topic]
            procs.start(name, cmd, cg)
            workers.append((name, port, cpu))
        for name, _, _ in workers:
            procs.wait_log(name, "Узел ")

        cmd = [args.bench, "-system", system, "-label", label, "-scenario", args.scenario,
               "-repeat", str(args.repeat), "-n", str(args.n), "-partitions", str(len(cpus))]
        if system == "module":
            cfg = {"listen": "127.0.0.1:8080", "balancer": args.balancer, "order": args.order,
                   "workers": [{"addr": f"127.0.0.1:{port}",
                                "weight": (weights[i] if weights else 1),
                                "capacity": args.capacity}
                               for i, (_, port, _) in enumerate(workers)]}
            cfg_path = os.path.join(logdir, "config.json")
            with open(cfg_path, "w") as f:
                json.dump(cfg, f)
            procs.start("module", [args.module, "-config", cfg_path])
            procs.wait_log("module", "подключён", 30)
            time.sleep(1.5)  # все узлы подключены
            cmd += ["-addr", "127.0.0.1:8080"]
        elif system == "rabbitmq":
            time.sleep(1)
            cmd += ["-addr", args.amqp]
        else:
            time.sleep(args.kafka_settle)  # ребалансировка consumer group
            cmd += ["-addr", args.kafka, "-kafka-topic", topic]

        out = os.path.join(outdir, f"{system}_{label}.json")
        cmd += ["-out", out, "-timeout", f"{args.bench_timeout}s", "-settle", f"{args.settle}s"]
        bench = subprocess.Popen(cmd, cwd=ROOT)
        if args.kill_node:
            # Отказ узла: через kill_at секунд после старта узел убивается SIGKILL.
            time.sleep(args.kill_at)
            victim = next(p for n, p, _ in procs.items if n == f"node{args.kill_node}")
            os.killpg(victim.pid, signal.SIGKILL)
            print(f"  отказ: node{args.kill_node} остановлен (SIGKILL) через {args.kill_at} с", flush=True)
        if bench.wait() != 0:
            raise RuntimeError(f"bench завершился с кодом {bench.returncode}")
        with open(out) as f:
            rep = json.load(f)
        rep["nodes"] = [{"name": n, "cpu": c} for n, _, c in workers]
        rep["balancer"] = ((args.balancer + ("+" + args.order if args.balancer == "ect" else ""))
                          if system == "module" else None)
        rep["capacity"] = args.capacity
        rep["killed"] = f"node{args.kill_node}@{args.kill_at}s" if args.kill_node else None
        with open(out, "w") as f:
            json.dump(rep, f)
        return rep
    finally:
        procs.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--systems", default="module,rabbitmq,kafka")
    ap.add_argument("--nodes", default="1,2,4,8", help="число одинаковых узлов")
    ap.add_argument("--cpu", type=float, default=0.2, help="квота CPU одного узла (0 — без квоты)")
    ap.add_argument("--hetero", default="", help="квоты неоднородных узлов, напр. 0.1,0.2,0.4,0.8")
    ap.add_argument("--weights", default="", help="веса узлов для модуля (по умолчанию = квотам)")
    ap.add_argument("--balancer", default="ect", help="балансировщик модуля: ect | least-loaded")
    ap.add_argument("--threads", type=int, default=1)
    ap.add_argument("--order", default="lpt", help="порядок внутри приоритета для ECT: lpt | fifo")
    ap.add_argument("--capacity", type=int, default=2)
    ap.add_argument("--scenario", default="mixed")
    ap.add_argument("--repeat", type=int, default=2)
    ap.add_argument("--n", type=int, default=300)
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--first-run", type=int, default=1, help="номер первого прогона (для дозапуска)")
    ap.add_argument("--tag", default="")
    ap.add_argument("--out", default=os.path.join(ROOT, "results", "raw"))
    ap.add_argument("--logs", default=os.path.join(tempfile.gettempdir(), "hpcbench-logs"))
    ap.add_argument("--bench", default=os.path.join(ROOT, "bin", "bench"))
    ap.add_argument("--module", default=os.path.join(ROOT, "bin", "module"))
    ap.add_argument("--amqp", default="amqp://guest:guest@127.0.0.1:5672/")
    ap.add_argument("--kafka", default="127.0.0.1:9092")
    ap.add_argument("--kafka-settle", type=float, default=12)
    ap.add_argument("--kill-node", type=int, default=0, help="номер узла, который убить во время прогона")
    ap.add_argument("--kill-at", type=float, default=3.0, help="через сколько секунд после старта")
    ap.add_argument("--bench-timeout", type=int, default=1800, help="таймаут ожидания ответов, с")
    ap.add_argument("--settle", type=float, default=0, help="ожидание повторных доставок после последнего ответа, с")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    os.makedirs(args.logs, exist_ok=True)

    if args.hetero:
        cpus = [float(x) for x in args.hetero.split(",")]
        weights = [float(x) for x in args.weights.split(",")] if args.weights else cpus
        configs = [(cpus, weights, "hetero")]
    else:
        configs = [([args.cpu] * int(n), None, f"n{n}") for n in args.nodes.split(",")]

    for run in range(args.first_run, args.first_run + args.runs):
        for cpus, weights, base in configs:
            for system in args.systems.split(","):
                label = f"{base}{args.tag}_{args.scenario}_r{run}"
                run_config(system, cpus, args, label, args.out, weights)


if __name__ == "__main__":
    main()
