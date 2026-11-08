"""Вычислительный узел.

Один и тот же код вычислений работает с тремя транспортами, чтобы сравнение
было честным:

  tcp       — постоянное TCP-соединение с модулем-диспетчером (основной режим);
  rabbitmq  — потребитель очереди RabbitMQ (RPC: reply_to + correlation_id);
  kafka     — потребитель топика Kafka в группе, ответы в топик результатов.

Во всех режимах узел получает одно и то же 48-байтовое тело задачи и отвечает
одним и тем же бинарным ответом TaskID(16) + Status(4) + MsgLen(4) + JSON.

Ответы не кешируются: нет фиксированного seed, модель обучается заново на
каждую задачу, в ответе — ID задачи, имя узла и время вычисления.

Примеры:
  python worker.py --port 9001 --threads 2
  python worker.py --transport rabbitmq --amqp amqp://guest:guest@localhost:5672/
  python worker.py --transport kafka --kafka localhost:9092
"""

import argparse
import csv
import json
import os
import signal
import socket
import struct
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
from sklearn.datasets import fetch_california_housing
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_squared_error, r2_score
from sklearn.model_selection import train_test_split

# ------------------------------------------------------------------ протокол

PREFIX = struct.Struct(">I")
BODY_SIZE = 48
TASK_BODY = struct.Struct(">16s16siqHH")  # ID, UserID, Priority, Timestamp, type, param
RESP_HEAD = struct.Struct(">16siI")         # TaskID, Status, MsgLen

TYPE_HEARTBEAT = 0x0000
TYPE_LINEAR_REGRESSION = 0x0001
TYPE_ETL = 0x0002
TYPE_GRADIENT_BOOSTING = 0x0003

STATUS_OK = 0
STATUS_COMPUTE_ERROR = 1
STATUS_BAD_REQUEST = 2

TYPE_NAMES = {
    TYPE_LINEAR_REGRESSION: "linear_regression",
    TYPE_ETL: "etl",
    TYPE_GRADIENT_BOOSTING: "gradient_boosting",
}

RABBIT_QUEUE = "hpc.tasks"
KAFKA_TASKS = "hpc.tasks"
KAFKA_RESULTS = "hpc.results"


class BadRequest(Exception):
    pass


def log(*args):
    print(time.strftime("%H:%M:%S"), *args, flush=True)


# ------------------------------------------------------------------ датасеты

BOSTON_CSV = os.environ.get(
    "BOSTON_CSV",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "BostonHousing.csv"))


def load_boston():
    """Boston Housing: 506 наблюдений, 13 признаков, цель — medv."""
    with open(BOSTON_CSV, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.reader(f))
    header, data = rows[0], rows[1:]
    arr = np.array([[float(v) for v in r] for r in data], dtype=np.float64)
    target = header.index("medv")
    return np.delete(arr, target, axis=1), arr[:, target]


def load_california():
    """California Housing: 20 640 наблюдений, 8 признаков. scikit-learn
    скачивает его при первом запуске и хранит в ~/scikit_learn_data
    (это исходные данные, а не ответы)."""
    ds = fetch_california_housing()
    return ds.data.astype(np.float64), ds.target.astype(np.float64)


# ------------------------------------------------------------------ вычисления

class Engine:
    def __init__(self, name, threads):
        self.name = name
        self.threads = threads
        self.lock = threading.Lock()
        self.active = 0
        self.queued = 0
        self.done = 0
        self.boston = load_boston()
        try:
            self.california = load_california()
            self.california_error = None
        except Exception as e:  # нет сети при первом запуске и т.п.
            self.california = None
            self.california_error = f"California Housing не загружен: {e}"
            log(self.california_error)
        self._warmup()

    def _warmup(self):
        """Прогрев и калибровка узла.

        1) Однократный прогон, чтобы ленивая инициализация sklearn/SciPy не
           попадала в замеры первой задачи.
        2) Калибровка: время на единицу параметра для каждого типа задачи на
           реальной мощности этого узла. Узел сообщает её диспетчеру в
           heartbeat, и балансировщик с первой задачи знает, какие задачи
           тяжёлые и какой узел быстрее. Результаты вычислений отбрасываются.
        """
        self.linear_regression()
        self.etl(1000)
        if self.california is not None:
            self.gradient_boosting(1)

        def timed(fn, *a):
            t0 = time.perf_counter()
            fn(*a)
            return (time.perf_counter() - t0) * 1000.0

        cal = {TYPE_LINEAR_REGRESSION: min(timed(self.linear_regression) for _ in range(3)),
               TYPE_ETL: timed(self.etl, 10000) / 10000}
        if self.california is not None:
            cal[TYPE_GRADIENT_BOOSTING] = timed(self.gradient_boosting, 10) / 10
        self.calibration = {str(k): round(v, 6) for k, v in cal.items()}
        log(f"Калибровка узла {self.name} (мс на единицу): {self.calibration}")

    def state(self):
        with self.lock:
            return {"type": "heartbeat", "node": self.name, "active": self.active,
                    "queued": self.queued, "done": self.done, "threads": self.threads,
                    "calibration": self.calibration}

    def enqueue(self):
        with self.lock:
            self.queued += 1

    def run(self, body):
        """Тело задачи (48 байт) → бинарный ответ без префикса длины."""
        task_id, _user, priority, _ts, ttype, param = TASK_BODY.unpack(body)
        with self.lock:
            self.queued = max(0, self.queued - 1)
            self.active += 1
        started_ns = time.time_ns()
        t0 = time.perf_counter()
        try:
            result, status = self.compute(ttype, param), STATUS_OK
        except BadRequest as e:
            result, status = {"status": "error", "error": str(e)}, STATUS_BAD_REQUEST
        except Exception as e:
            result, status = {"status": "error", "error": f"{type(e).__name__}: {e}"}, STATUS_COMPUTE_ERROR
        compute_ms = (time.perf_counter() - t0) * 1000.0
        with self.lock:
            self.active -= 1
            self.done += 1
        result.update({
            "task_id": task_id.hex(),
            "task_type": TYPE_NAMES.get(ttype, f"0x{ttype:04x}"),
            "priority": priority,
            "node": self.name,
            "node_pid": os.getpid(),
            "started_at_ns": started_ns,
            "finished_at_ns": time.time_ns(),
            "compute_ms": round(compute_ms, 3),
        })
        msg = json.dumps(result, ensure_ascii=False).encode("utf-8")
        return task_id, RESP_HEAD.pack(task_id, status, len(msg)) + msg

    def compute(self, ttype, param):
        if ttype == TYPE_LINEAR_REGRESSION:
            return self.linear_regression()
        if ttype == TYPE_ETL:
            return self.etl(param or 10000)
        if ttype == TYPE_GRADIENT_BOOSTING:
            return self.gradient_boosting(param or 20)
        raise BadRequest(f"неизвестный тип задачи 0x{ttype:04x}")

    # 0x0001: линейная регрессия (МНК), Boston Housing
    def linear_regression(self):
        X, y = self.boston
        seed = int(np.random.default_rng().integers(2**31))  # без фиксированного seed
        X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, random_state=seed)
        model = LinearRegression().fit(X_tr, y_tr)
        y_pred = model.predict(X_te)
        return {"status": "success", "n_train": len(X_tr), "n_test": len(X_te),
                "r2": round(float(r2_score(y_te, y_pred)), 6),
                "mse": round(float(mean_squared_error(y_te, y_pred)), 6),
                "intercept": round(float(model.intercept_), 6)}

    # 0x0002: ETL на синтетических данных датчиков (новые данные на каждую задачу)
    def etl(self, rows):
        rng = np.random.default_rng()
        sensor = rng.integers(1, 101, rows)
        temp = rng.normal(70, 15, rows)
        pressure = rng.normal(1013, 50, rows)
        humidity = rng.normal(50, 20, rows)
        ts = np.datetime64("2026-01-01T00:00") + np.arange(rows).astype("timedelta64[m]")
        is_error = rng.random(rows) < 0.03  # 3 % записей со статусом ERROR

        ok = ~is_error  # очистка
        sensor, temp, pressure, humidity, ts = sensor[ok], temp[ok], pressure[ok], humidity[ok], ts[ok]

        def z(a):  # Z-нормализация
            return (a - a.mean()) / a.std()
        tz, pz, hz = z(temp), z(pressure), z(humidity)

        ids, inv = np.unique(sensor, return_inverse=True)  # агрегация по датчикам
        counts = np.bincount(inv)
        mean_t = np.bincount(inv, tz) / counts
        mean_p = np.bincount(inv, pz) / counts
        mean_h = np.bincount(inv, hz) / counts
        return {"status": "success", "rows_in": int(rows),
                "rows_error_removed": int(is_error.sum()), "rows_processed": int(ok.sum()),
                "sensors": int(len(ids)), "time_range": [str(ts[0]), str(ts[-1])],
                "hottest_sensor": int(ids[np.argmax(mean_t)]),
                "max_mean_temp_z": round(float(mean_t.max()), 6),
                "mean_pressure_z_spread": round(float(mean_p.max() - mean_p.min()), 6),
                "mean_humidity_z_spread": round(float(mean_h.max() - mean_h.min()), 6)}

    # 0x0003: градиентный бустинг, California Housing
    def gradient_boosting(self, n_estimators):
        if self.california is None:
            raise RuntimeError(self.california_error or "датасет не загружен")
        X, y = self.california
        seed = int(np.random.default_rng().integers(2**31))
        X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, random_state=seed)
        model = GradientBoostingRegressor(n_estimators=n_estimators, max_depth=4,
                                          learning_rate=0.1, random_state=seed)
        model.fit(X_tr, y_tr)
        y_pred = model.predict(X_te)
        return {"status": "success", "n_estimators": int(n_estimators),
                "n_train": len(X_tr), "n_test": len(X_te),
                "r2": round(float(r2_score(y_te, y_pred)), 6),
                "mse": round(float(mean_squared_error(y_te, y_pred)), 6)}


# ------------------------------------------------------------------ транспорт: TCP

def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("соединение закрыто")
        buf += chunk
    return bytes(buf)


def serve_tcp(engine, port):
    pool = ThreadPoolExecutor(max_workers=engine.threads)
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", port))
    srv.listen(16)
    log(f"Узел {engine.name}: TCP-порт {port}, потоков {engine.threads}")

    def serve(conn, addr):
        wlock = threading.Lock()

        def send(payload):
            with wlock:
                conn.sendall(PREFIX.pack(len(payload)) + payload)

        def job(body):
            _, payload = engine.run(body)
            try:
                send(payload)
            except OSError as e:
                log(f"Ответ не отправлен: {e}")

        try:
            while True:
                (n,) = PREFIX.unpack(recv_exact(conn, 4))
                if n != BODY_SIZE:
                    log(f"Некорректная длина сообщения {n} от {addr}")
                    return
                body = recv_exact(conn, BODY_SIZE)
                task_id, _, _, _, ttype, _ = TASK_BODY.unpack(body)
                if ttype == TYPE_HEARTBEAT:
                    msg = json.dumps(engine.state()).encode()
                    send(RESP_HEAD.pack(task_id, STATUS_OK, len(msg)) + msg)
                    continue
                engine.enqueue()
                pool.submit(job, body)
        except (ConnectionError, OSError) as e:
            log(f"Диспетчер {addr} отключился: {e}")
        finally:
            conn.close()

    while True:
        conn, addr = srv.accept()
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        log(f"Подключение диспетчера {addr}")
        threading.Thread(target=serve, args=(conn, addr), daemon=True).start()


# ------------------------------------------------------------------ транспорт: RabbitMQ

def serve_rabbitmq(engine, url):
    import pika

    params = pika.URLParameters(url)
    params.heartbeat = 600
    while True:
        try:
            conn = pika.BlockingConnection(params)
            break
        except pika.exceptions.AMQPConnectionError:
            log("RabbitMQ недоступен, повтор через 2 с")
            time.sleep(2)
    ch = conn.channel()
    ch.queue_declare(RABBIT_QUEUE, arguments={"x-max-priority": 10})
    ch.basic_qos(prefetch_count=engine.threads)
    pool = ThreadPoolExecutor(max_workers=engine.threads)
    log(f"Узел {engine.name}: RabbitMQ {url}, prefetch {engine.threads}")

    def on_message(channel, method, props, body):
        engine.enqueue()

        def job():
            _, payload = engine.run(body)

            def reply():
                channel.basic_publish("", props.reply_to, payload,
                                      pika.BasicProperties(correlation_id=props.correlation_id))
                channel.basic_ack(method.delivery_tag)
            conn.add_callback_threadsafe(reply)
        pool.submit(job)

    ch.basic_consume(RABBIT_QUEUE, on_message)
    ch.start_consuming()


# ------------------------------------------------------------------ транспорт: Kafka

def serve_kafka(engine, servers, group, topic):
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.errors import KafkaError  # 2.x: NoBrokersAvailable, 3.x: иные подклассы

    while True:
        try:
            producer = KafkaProducer(bootstrap_servers=servers, linger_ms=0, acks=1)
            consumer = KafkaConsumer(topic, bootstrap_servers=servers, group_id=group,
                                     enable_auto_commit=True, auto_offset_reset="earliest",
                                     max_poll_records=engine.threads, fetch_max_wait_ms=10)
            break
        except KafkaError:
            log("Kafka недоступна, повтор через 2 с")
            time.sleep(2)
    pool = ThreadPoolExecutor(max_workers=engine.threads)
    log(f"Узел {engine.name}: Kafka {servers}, топик {topic}, группа {group}, потоков {engine.threads}")

    def job(body):
        task_id, payload = engine.run(body)
        producer.send(KAFKA_RESULTS, key=task_id, value=payload)
        producer.flush()

    # Потребитель Kafka читает свою партицию последовательно: следующая порция
    # берётся, когда текущая обработана (как обычный consumer-воркер).
    try:
        while True:
            batch = consumer.poll(timeout_ms=100)
            futures = []
            for records in batch.values():
                for rec in records:
                    if len(rec.value) != BODY_SIZE or TASK_BODY.unpack(rec.value)[4] == TYPE_HEARTBEAT:
                        continue  # служебное сообщение прогрева
                    engine.enqueue()
                    futures.append(pool.submit(job, rec.value))
            for f in futures:
                f.result()
    finally:
        consumer.close()  # корректно покинуть группу, без ожидания session timeout
        producer.close()


# ------------------------------------------------------------------ запуск

def main():
    ap = argparse.ArgumentParser(description="Вычислительный узел")
    ap.add_argument("port_pos", nargs="?", type=int, help=argparse.SUPPRESS)
    ap.add_argument("threads_pos", nargs="?", type=int, help=argparse.SUPPRESS)
    ap.add_argument("--transport", choices=["tcp", "rabbitmq", "kafka"],
                    default=os.environ.get("TRANSPORT", "tcp"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", 9001)))
    ap.add_argument("--threads", type=int, default=int(os.environ.get("THREADS", 2)))
    ap.add_argument("--name", default=os.environ.get("NODE_NAME"))
    ap.add_argument("--amqp", default=os.environ.get("AMQP_URL", "amqp://guest:guest@localhost:5672/"))
    ap.add_argument("--kafka", default=os.environ.get("KAFKA_SERVERS", "localhost:9092"))
    ap.add_argument("--kafka-group", default=os.environ.get("KAFKA_GROUP", "hpc-workers"))
    ap.add_argument("--kafka-topic", default=os.environ.get("KAFKA_TOPIC", KAFKA_TASKS))
    a = ap.parse_args()
    port = a.port_pos or a.port              # совместимость: worker.py 9001 2
    threads = a.threads_pos or a.threads
    name = a.name or f"{socket.gethostname()}:{port}"

    engine = Engine(name, threads)
    if a.transport == "tcp":
        serve_tcp(engine, port)
    elif a.transport == "rabbitmq":
        serve_rabbitmq(engine, a.amqp)
    else:
        serve_kafka(engine, a.kafka, a.kafka_group, a.kafka_topic)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))  # docker stop → корректное завершение
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
