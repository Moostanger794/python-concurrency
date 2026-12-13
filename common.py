import asyncio
import multiprocessing as mp
import os
import threading
import time
from concurrent.futures import Future
from statistics import mean

SCALE = float(os.getenv("LAB_SCALE", "1"))
REPEATS = 3


def check(ok, message="Результаты не совпали"):
    if not ok:
        raise AssertionError(message)


def compare(methods, validate=lambda result: None):
    times = {}
    for name, run in methods.items():
        samples = []
        print("\n", name)
        for _ in range(REPEATS):
            start = time.perf_counter()
            result = run()
            samples.append(time.perf_counter() - start)
            validate(result)
        print("Замеры (с):", *(f"{v:.5f}" for v in samples))
        times[name] = mean(samples)
    print("Способ                 | Среднее, с")
    for name, value in times.items():
        print(f"{name:22} | {value:.6f}")
    return times


def threads(fn, items):
    def execute(future, arg):
        try:
            future.set_result(fn(arg))
        except Exception as error:
            future.set_exception(error)

    results = [Future() for _ in items]
    jobs = [threading.Thread(target=execute, args=(f, x))
            for f, x in zip(results, items)]
    for job in jobs:
        job.start()
    for job in jobs:
        job.join()
    return [f.result() for f in results]


def send_result(fn, index, item, queue):
    try:
        queue.put((index, fn(item), None))
    except Exception as error:
        queue.put((index, None, repr(error)))


def processes(fn, items):
    queue = mp.Queue()
    jobs = [mp.Process(target=send_result, args=(fn, i, x, queue))
            for i, x in enumerate(items)]
    try:
        for job in jobs:
            job.start()
        rows = sorted(queue.get(timeout=120) for _ in jobs)
        for job in jobs:
            job.join()
            check(job.exitcode == 0, "Ошибка процесса")
        for i, _, error in rows:
            if error:
                raise RuntimeError(f"Задача {i}: {error}")
        return [value for _, value, _ in rows]
    finally:
        for job in jobs:
            if job.is_alive():
                job.terminate()
                job.join()
        queue.close()


def interval(name, seconds, origin):
    start = time.perf_counter() - origin
    print(name, "начало")
    time.sleep(seconds * SCALE)
    end = time.perf_counter() - origin
    print(name, "конец")
    return name, start, end


async def async_interval(name, seconds, origin):
    start = time.perf_counter() - origin
    print(name, "начало")
    await asyncio.sleep(seconds * SCALE)
    end = time.perf_counter() - origin
    print(name, "конец")
    return name, start, end


def chart(rows):
    end = max(b for _, _, b in rows)
    print("Задача   | Старт, с | Конец, с | Диаграмма")
    for name, a, b in rows:
        left = round(48 * a / end)
        width = max(1, round(48 * b / end) - left)
        print(f"{name:8} | {a:8.4f} | {b:8.4f} | " + " " * left + "=" * width)
    print(f"До завершения последней задачи: {end:.4f} с")


def pair_check(rows):
    check([r[0] for r in rows] == ["task_a", "task_b"])
    check(all(b - a >= d * SCALE - 0.016 for (_, a, b), d in zip(rows, (3, 5))))
    chart(rows)

