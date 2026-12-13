import math
import multiprocessing as mp
import random
import time
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext

from common import check, compare, processes


def calculate(number):
    return sum(i*i for i in range(1, number+1))


def pool_map(fn, items):
    with ProcessPoolExecutor(4) as pool:
        return list(pool.map(fn, items))


def benchmark(fn, items, reference, individual=True, pool=False, total=None):
    methods = {"Последовательно": lambda: list(map(fn, items))}
    if individual:
        methods["Process"] = lambda: processes(fn, items)
    if pool:
        methods["ProcessPoolExecutor"] = lambda: pool_map(fn, items)

    def verify(values):
        check(values == reference)
        if fn == process_chunk:
            combined = (min(r[0] for r in values), max(r[1] for r in values),
                        sum(r[2] for r in values))
            check(combined == total)
            print("Части:", values, "итог:", combined)
        elif fn == calculate_factorial:
            print("Число бит:", [v.bit_length() for v in values])
        else:
            print("Результаты:", values)

    times = compare(methods, verify)
    for name in list(times)[1:]:
        print(name, "ускорение относительно последовательного:",
              round(times["Последовательно"] / times[name], 3))


def ex9():
    numbers = range(500000, 2500000, 500000)
    benchmark(calculate, numbers, [n*(n+1)*(2*n+1)//6 for n in numbers])


def process_chunk(data):
    return min(data), max(data), sum(data)


def ex10():
    rng = random.Random(42)
    data = [rng.randrange(256) for _ in range(10_000_000)]
    size = len(data)//4
    parts = [data[i:i+size] for i in range(0, len(data), size)]
    check(sum(map(len, parts)) == len(data))
    total = process_chunk(data)
    del data
    benchmark(process_chunk, parts, list(map(process_chunk, parts)), total=total)


def calculate_factorial(number):
    if number < 0:
        raise ValueError("Отрицательное число")
    return math.factorial(number)


def ex11():
    numbers = list(range(1000, 21000, 1000))
    try:
        benchmark(calculate_factorial, numbers, list(map(math.factorial, numbers)), pool=True)
    except (ValueError, RuntimeError, OverflowError) as error:
        print("Ошибка вычисления факториала:", error)
        raise


def simulate(city):
    population, infected = city
    for _ in range(1000):
        infected += 0.006 * infected * (1 - infected/population)
    return round(infected)


def ex12():
    for count in (4, 40, 100):
        cities = [(10000 + 100*i, 1 + i % 15) for i in range(count)]
        print("Число населённых пунктов:", count)
        expected = list(map(simulate, cities))
        check(all(start <= n <= pop for (pop, start), n in zip(cities, expected)))
        benchmark(simulate, cities, expected, individual=False, pool=True)


def exchange(first, incoming, outgoing, pipe):
    receive = incoming.recv if pipe else lambda: incoming.get(timeout=15)
    send = outgoing.send if pipe else outgoing.put
    try:
        if first:
            rng = random.Random(42)
            data = [rng.randint(1, 1000) for _ in range(100)]
            send(data)
            result = receive()
            print("Сумма, среднее, минимум, максимум:", result, flush=True)
            check(result == (sum(data), sum(data)/100, min(data), max(data)))
        else:
            data = receive()
            send((sum(data), sum(data)/len(data), min(data), max(data)))
    finally:
        incoming.close()
        if outgoing is not incoming:
            outgoing.close()


def run_exchange(pipe):
    a, b = mp.Pipe() if pipe else (mp.Queue(), mp.Queue())
    pairs = [(a, a), (b, b)] if pipe else [(a, b), (b, a)]
    jobs = [mp.Process(target=exchange, args=(i == 0, x, y, pipe))
            for i, (x, y) in enumerate(pairs)]
    for job in jobs:
        job.start()
    a.close()
    b.close()
    for job in jobs:
        job.join(30)
        if job.is_alive():
            job.terminate()
            job.join()
    check(all(job.exitcode == 0 for job in jobs))


def ex13():
    compare({"Pipe": lambda: run_exchange(True), "Queue": lambda: run_exchange(False)})


def withdraw_many(args):
    balance, guard, gate = args
    gate.wait(timeout=30)
    success = 0
    for _ in range(100):
        with guard if guard is not None else nullcontext():
            current = balance.value
            if current >= 100:
                if guard is None:
                    time.sleep(0.0001)
                balance.value = current - 100
                success += 1
    return success


def shared_account(safe):
    balance = mp.Value("i", 100000, lock=False)
    guard = mp.Lock() if safe else None
    gate = mp.Barrier(10)
    success = sum(processes(withdraw_many, [(balance, guard, gate)] * 10))
    expected = 100000 - success*100
    print("Успехов", success, "отказов", 1000-success, "остаток", balance.value,
          "ожидалось", expected, "совпало:", expected == balance.value)
    if safe:
        check(success == 1000 and balance.value == expected == 0)


def ex14():
    compare({"Без защиты": lambda: shared_account(False),
             "Lock": lambda: shared_account(True)})

