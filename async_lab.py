import asyncio
import random
import time

from common import SCALE, async_interval, check, compare, pair_check


async def task_a():
    return await async_interval("task_a", 3, origin)


async def task_b():
    return await async_interval("task_b", 5, origin)


async def pair(concurrent):
    global origin
    origin = time.perf_counter()
    if concurrent:
        return await asyncio.gather(task_a(), task_b())
    return [await task_a(), await task_b()]


def ex15():
    compare({"await": lambda: asyncio.run(pair(False)),
             "gather": lambda: asyncio.run(pair(True))}, pair_check)


async def process_order(order_id):
    print("Начат заказ", order_id)
    await asyncio.sleep(random.Random(order_id).uniform(1, 4) * SCALE)
    return order_id, "готов"


async def orders(count, limit=None, sequential=False):
    semaphore = asyncio.Semaphore(limit or count)
    started, finished = [], []
    active = peak = 0

    async def execute(i):
        nonlocal active, peak
        async with semaphore:
            started.append(i)
            active += 1
            peak = max(active, peak)
            print("В работе:", active)
            try:
                result = await process_order(i)
                finished.append(i)
                return result
            finally:
                active -= 1

    ids = list(range(1, count+1))
    if sequential:
        results = [await execute(i) for i in ids]
    else:
        results = await asyncio.gather(*(execute(i) for i in ids))
    print("Старт:", started, "финиш:", finished, "пик:", peak)
    print(results)
    check(sorted(started) == sorted(finished) == ids)
    check(results == [(i, "готов") for i in ids])
    check(peak == (1 if sequential else limit or count) and active == 0)


def ex16():
    compare({"По очереди": lambda: asyncio.run(orders(10, sequential=True)),
             "gather": lambda: asyncio.run(orders(10))})


def ex17():
    compare({f"Лимит {n}": lambda n=n: asyncio.run(orders(15, n))
             for n in (1, 3, 5, 15)})


async def fetch_data(source_id):
    print("Запрос", source_id)
    await asyncio.sleep(random.uniform(1, 5) * SCALE)
    if random.random() < 0.25:
        raise ConnectionError(f"Недоступен источник {source_id}")
    return source_id, f"Данные {source_id}"


async def collect():
    semaphore = asyncio.Semaphore(4)

    async def request(i):
        async with semaphore:
            return await fetch_data(i)

    results = await asyncio.gather(*(request(i) for i in range(1, 11)),
                                   return_exceptions=True)
    failed = []
    for i, result in enumerate(results, 1):
        if isinstance(result, ConnectionError):
            failed.append(i)
        elif isinstance(result, BaseException):
            raise result
        else:
            check(result == (i, f"Данные {i}"))
            print(result)
    print("Ошибки у источников:", failed)
    check(len(results) == 10)


def ex18():
    compare({"Сбор данных": lambda: asyncio.run(collect())})


async def worker(number):
    print(number, "выполняется")
    try:
        await asyncio.sleep(10 * SCALE)
    except asyncio.CancelledError:
        print(number, "отменена")
        raise
    print(number, "завершена")
    return number


async def cancellation():
    tasks = []
    for i in range(1, 6):
        tasks.append(asyncio.create_task(worker(i)))
        print(i, "создана")
    await asyncio.sleep(3 * SCALE)
    for task in tasks[:2]:
        task.cancel()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    check(all(t.cancelled() for t in tasks[:2]) and results[2:] == [3, 4, 5])


def ex19():
    asyncio.run(cancellation())


async def pause(name, blocking, events):
    events.append(name + "+")
    print(name, "начало")
    if blocking:
        time.sleep(3 * SCALE)
    else:
        await asyncio.sleep(3 * SCALE)
    events.append(name + "-")
    print(name, "конец")


async def worker_a(blocking, events):
    await pause("A", blocking, events)


async def worker_b(blocking, events):
    await pause("B", blocking, events)


async def experiment(blocking):
    events = []
    await asyncio.gather(worker_a(blocking, events), worker_b(blocking, events))
    check(events == (["A+", "A-", "B+", "B-"] if blocking
                     else ["A+", "B+", "A-", "B-"]))


def ex20():
    compare({"time.sleep": lambda: asyncio.run(experiment(True)),
             "asyncio.sleep": lambda: asyncio.run(experiment(False))})
