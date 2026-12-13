import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext

from common import SCALE, check, compare, interval, pair_check, threads


def task_a():
    return interval("task_a", 3, origin)


def task_b():
    return interval("task_b", 5, origin)


def ex1():
    def run(parallel):
        global origin
        origin = time.perf_counter()
        if parallel:
            return threads(lambda fn: fn(), [task_a, task_b])
        return [task_a(), task_b()]

    compare({"Последовательно": lambda: run(False),
             "Thread": lambda: run(True)}, pair_check)


def ex2():
    ids = range(1, 11)
    lock = threading.Lock()
    active = peak = 0

    def download(i):
        nonlocal active, peak
        name = f"file_{i}.txt"
        with lock:
            active += 1
            peak = max(active, peak)
            print(name, "начало")
        start = time.perf_counter()
        time.sleep((0.2 + i / 20) * SCALE)
        elapsed = time.perf_counter() - start
        with lock:
            active -= 1
            print(name, "готов", round(elapsed, 4), "с")
        return name, elapsed

    def run(limit):
        nonlocal peak
        peak = 0
        if limit == 1:
            rows = list(map(download, ids))
        elif limit == 10:
            rows = threads(download, ids)
        else:
            with ThreadPoolExecutor(3) as pool:
                rows = list(pool.map(download, ids))
        print("Пик загрузок:", peak)
        check(0 < peak <= limit and active == 0)
        check([n for n, _ in rows] == [f"file_{i}.txt" for i in ids])

    compare({"Последовательно": lambda: run(1), "Thread": lambda: run(10),
             "ThreadPoolExecutor": lambda: run(3)})


counter = 0
lock = threading.Lock()


def increment(protected=False, delay=False):
    global counter
    for i in range(100_000):
        if protected:
            with lock:
                counter += 1
        elif delay and i % 1000 == 0:
            old = counter
            time.sleep(0.0001)
            counter = old + 1
        else:
            counter += 1


def count(protected=False, delay=False):
    global counter
    counter = 0
    threads(lambda _: increment(protected, delay), range(5))
    print("Счётчик:", counter, "ожидалось 500000, потеряно", 500000 - counter)
    if protected:
        check(counter == 500000)


def ex3():
    compare({"Без защиты": count, "С задержкой": lambda: count(delay=True)})


def ex4():
    compare({"Без защиты": count, "Lock": lambda: count(True)})


class BankAccount:
    def __init__(self, balance, protected=True, recursive=False):
        self.balance = balance
        self.lock = threading.RLock() if recursive else threading.Lock()
        self.protected = protected
        self.log = []

    def change(self, delta):
        with self.lock if self.protected else nullcontext():
            before = self.balance
            success = before + delta >= 0
            if success:
                if not self.protected:
                    time.sleep(0.002)
                self.balance = before + delta
            self.log.append((delta, success, self.balance))
            print(f"{delta:+} руб.", "успех" if success else "отказ", self.balance)
            return success

    def withdraw(self, amount):
        check(amount > 0)
        return self.change(-amount)

    def deposit(self, amount):
        check(amount > 0)
        return self.change(amount)

    def get_balance(self):
        with self.lock:
            return self.balance

    def withdraw_with_report(self, amount):
        with self.lock:
            initial = self.balance
            success = self.withdraw(amount)
            return initial, amount, success, self.get_balance()


def bank(deltas):
    def run(safe):
        account = BankAccount(10000, safe)
        gate = threading.Barrier(len(deltas))

        def operation(d):
            gate.wait(timeout=10)
            return account.deposit(d) if d > 0 else account.withdraw(-d)

        successes = sum(threads(operation, deltas))
        expected = 10000
        valid = len(account.log) == len(deltas)
        for delta, ok, balance in account.log:
            valid &= ok == (expected + delta >= 0)
            if ok:
                expected += delta
            valid &= expected == balance and balance >= 0
        print("Начало 10000, успехов", successes, "отказов", len(deltas)-successes,
              "остаток", account.balance, "по журналу", expected, "согласован:", valid)
        if safe:
            check(valid and expected == account.balance)
            check(successes == (10 if deltas[0] == -1000 else 20))

    compare({"Без защиты": lambda: run(False), "Lock": lambda: run(True)})


def ex5():
    bank([-1000] * 20)


def ex6():
    bank([500] * 5 + [-700] * 10 + [-300] * 5)


def ex7():
    account = BankAccount(10000, recursive=True)
    report = account.withdraw_with_report(1000)
    print("До, сумма, успех, после:", report)
    check(report == (10000, 1000, True, 9000))
    ordinary = BankAccount(10000)
    ordinary.lock = TimedLock()
    try:
        ordinary.withdraw_with_report(1000)
    except TimeoutError:
        print("Повторный захват Lock не удался. Без тайм-аута поток завис бы.")
        check(ordinary.get_balance() == 10000)
    else:
        raise AssertionError("Ожидался тайм-аут")


class TimedLock:
    """Ограничиваем время ожидания для безопасной демонстрации зависания."""
    def __init__(self):
        self.lock = threading.Lock()

    def __enter__(self):
        if not self.lock.acquire(timeout=0.1):
            raise TimeoutError
        return self

    def __exit__(self, *args):
        self.lock.release()


def ex8():
    orders = queue.Queue()
    done = []
    guard = threading.Lock()

    def produce(p):
        for i in range(5):
            orders.put((5*p+i, ["Книга", "Ручка"][p], i+1))

    def consume():
        while True:
            order = orders.get()
            try:
                if order is None:
                    return
                time.sleep(0.05 * SCALE)
                with guard:
                    done.append(order[0])
                    print(threading.current_thread().name, "выполнен", order)
            finally:
                orders.task_done()

    consumers = [threading.Thread(target=consume) for _ in range(3)]
    for thread in consumers:
        thread.start()
    threads(produce, range(2))
    for _ in consumers:
        orders.put(None)
    orders.join()
    for thread in consumers:
        thread.join()
    check(sorted(done) == list(range(10)))
