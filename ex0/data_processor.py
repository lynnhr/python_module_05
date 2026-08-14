import abc
import typing

Number = int | float
LogEntry = dict[str, str]


class DataProcessor(abc.ABC):
    def __init__(self, name: str) -> None:
        self.name = name
        self._items: list[tuple[int, str]] = []
        self._total = 0

    @abc.abstractmethod
    def validate(self, data: typing.Any) -> bool:
        ...

    @abc.abstractmethod
    def ingest(self, data: typing.Any) -> None:
        ...

    def output(self) -> tuple[int, str]:
        if not self._items:
            raise ValueError(f"{self.name}: no data to output")
        return self._items.pop(0)

    @property
    def total(self) -> int:
        return self._total

    @property
    def remaining(self) -> int:
        return len(self._items)

    def _store(self, values: list[str]) -> None:
        for value in values:
            self._items.append((self._total, value))
            self._total += 1


class NumericProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__("Numeric Processor")

    @staticmethod
    def _is_number(item: typing.Any) -> bool:
        return isinstance(item, (int, float)) and not isinstance(item, bool)

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, list):
            return bool(data) and all(self._is_number(i) for i in data)
        return self._is_number(data)

    def ingest(self, data: Number | list[Number]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        items = data if isinstance(data, list) else [data]
        self._store([str(item) for item in items])


class TextProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__("Text Processor")

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, list):
            return bool(data) and all(isinstance(i, str) for i in data)
        return isinstance(data, str)

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Improper text data")
        items = data if isinstance(data, list) else [data]
        self._store(list(items))


class LogProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__("Log Processor")

    @staticmethod
    def _is_entry(item: typing.Any) -> bool:
        return (
            isinstance(item, dict)
            and bool(item)
            and all(isinstance(key, str) for key in item)
            and all(isinstance(value, str) for value in item.values())
        )

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, list):
            return bool(data) and all(self._is_entry(i) for i in data)
        return self._is_entry(data)

    def ingest(self, data: LogEntry | list[LogEntry]) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")
        items = data if isinstance(data, list) else [data]
        self._store([": ".join(entry.values()) for entry in items])


def main() -> None:
    print("=== Code Nexus - Data Processor ===")

    numeric = NumericProcessor()
    print("\nTesting Numeric Processor...")
    print(f"Trying to validate input '42': {numeric.validate(42)}")
    print(f"Trying to validate input 'Hello': {numeric.validate('Hello')}")
    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        numeric.ingest("foo")
    except ValueError as error:
        print(f"Got exception: {error}")
    numbers: list[Number] = [1, 2, 3, 4, 5]
    print(f"Processing data: {numbers}")
    numeric.ingest(numbers)
    print("Extracting 3 values...")
    for _ in range(3):
        rank, value = numeric.output()
        print(f"Numeric value {rank}: {value}")

    text = TextProcessor()
    print("\nTesting Text Processor...")
    print(f"Trying to validate input '42': {text.validate(42)}")
    words = ["Hello", "Nexus", "World"]
    print(f"Processing data: {words}")
    text.ingest(words)
    print("Extracting 1 value...")
    rank, value = text.output()
    print(f"Text value {rank}: {value}")

    logs = LogProcessor()
    print("\nTesting Log Processor...")
    print(f"Trying to validate input 'Hello': {logs.validate('Hello')}")
    entries = [
        {"log_level": "NOTICE", "log_message": "Connection to server"},
        {"log_level": "ERROR", "log_message": "Unauthorized access!!"},
    ]
    print(f"Processing data: {entries}")
    logs.ingest(entries)
    print("Extracting 2 values...")
    for _ in range(2):
        rank, value = logs.output()
        print(f"Log entry {rank}: {value}")


if __name__ == "__main__":
    main()
