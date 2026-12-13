import argparse
import os


def main():
    parser = argparse.ArgumentParser(description="Практикум по конкурентности")
    parser.add_argument("tasks", nargs="*", type=int, help="Номера задач 1–22")
    parser.add_argument("--fast", action="store_true", help="Сократить ожидания в 100 раз")
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    if args.repeat < 2 or any(i not in range(1, 23) for i in args.tasks):
        parser.error("Нужны номера 1–22 и минимум два повтора")
    os.environ["LAB_SCALE"] = "0.01" if args.fast else "1"
    import common
    import thread_lab
    import process_lab
    import async_lab
    import mixed_lab
    common.REPEATS = args.repeat
    if args.fast:
        print("Проверочный режим: ожидания сокращены в 100 раз")
    for number in args.tasks or range(1, 23):
        module = (thread_lab if number <= 8 else process_lab if number <= 14
                  else async_lab if number <= 20 else mixed_lab)
        print(f"\n=== Задача {number} ===", flush=True)
        getattr(module, f"ex{number}")()
        print(f"Проверка {number} пройдена", flush=True)


if __name__ == "__main__":
    main()
