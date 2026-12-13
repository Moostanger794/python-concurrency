import asyncio
import time
from concurrent.futures import ThreadPoolExecutor

from common import SCALE, async_interval, chart, check, compare, interval, processes, threads


def ex21():
    names = [f"IO-{i}" for i in range(1, 11)]

    async def concurrent(origin):
        return await asyncio.gather(*(async_interval(n, 2, origin) for n in names))

    def run(method):
        start = time.perf_counter()

        def wait(name):
            return interval(name, 2, start)

        if method == "threading":
            return threads(wait, names)
        if method == "ThreadPoolExecutor":
            with ThreadPoolExecutor(10) as pool:
                return list(pool.map(wait, names))
        if method == "asyncio":
            return asyncio.run(concurrent(start))
        return list(map(wait, names))

    def validate(rows):
        check([n for n, _, _ in rows] == names)
        check(all(b-a >= 2*SCALE - 0.016 for _, a, b in rows))
        chart(rows)

    compare({m: lambda m=m: run(m) for m in
             ("Последовательно", "threading", "ThreadPoolExecutor", "asyncio")}, validate)


def calculate(number):
    return sum(i*i + i*i*i for i in range(1, number+1))


async def compute(numbers):
    async def one(n):
        return calculate(n)
    return await asyncio.gather(*(one(n) for n in numbers))


def ex22():
    numbers = range(500000, 2500000, 500000)
    expected = [n*(n+1)*(2*n+1)//6 + (n*(n+1)//2)**2 for n in numbers]

    def validate(values):
        print(values)
        check(values == expected)

    compare({"Последовательно": lambda: list(map(calculate, numbers)),
             "threading": lambda: threads(calculate, numbers),
             "multiprocessing": lambda: processes(calculate, numbers),
             "asyncio": lambda: asyncio.run(compute(numbers))}, validate)

