#!/usr/bin/python3

from abc import ABC, abstractmethod
from typing import Any, Protocol

TupData = tuple[int, str]


class ExportPlugin(Protocol):
    def process_output(self, data: list[TupData]) -> None: ...


class CsvExportPlugin:
    def process_output(self, data: list[TupData]) -> None:
        print("CSV Output:")
        length = len(data)
        x = 0
        while x < length:
            print(f"{data[x][1]}", end="")
            x += 1
            if x < length:
                print(",", end="")
            else:
                print("")


class JsonExportPlugin:
    def process_output(self, data: list[TupData]) -> None:
        print("JSON Output:")
        length = len(data)
        x = 0
        print("{", end="")
        while x < length:
            print(f'"item_{data[x][0]}": "{data[x][1]}"', end="")
            x += 1
            if x < length:
                print(", ", end="")
            else:
                print("}")


class DataProcessor(ABC):
    name = "Data Processor"

    def __init__(self) -> None:
        self._tuples: list[TupData] = []
        self._rank: int = 0
        self._count: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool: ...

    @abstractmethod
    def ingest(self, data: Any) -> None:
        if isinstance(data, list):
            for elem in data:
                tup: TupData = (self._rank, str(elem))
                self._tuples.append(tup)
                self._rank += 1
                self._count += 1
        else:
            tup = (self._rank, str(data))
            self._tuples.append(tup)
            self._rank += 1
            self._count += 1

    def output(self) -> TupData:
        if not self._tuples:
            return (-1, "")
        return self._tuples.pop(0)


class NumericProcessor(DataProcessor):
    name = "Numeric Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, bool):
            return False
        if isinstance(data, list):
            for elem in data:
                if not isinstance(elem, float) and not isinstance(elem, int):
                    return False
            return True
        elif isinstance(data, float) or isinstance(data, int):
            return True
        return False

    def ingest(self, data: float | int | list[float | int]) -> None:
        try:
            if self.validate(data) is False:
                raise TypeError("Improper numeric data")
        except TypeError as err_mes:
            print(f"Got exception: {err_mes}")
            return
        else:
            super().ingest(data)


class TextProcessor(DataProcessor):
    name = "Text Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            for elem in data:
                if not isinstance(elem, str):
                    return False
            return True
        elif isinstance(data, str):
            return True
        else:
            return False

    def ingest(self, data: str | list[str]) -> None:
        try:
            if self.validate(data) is False:
                raise TypeError("Improper Text data")
        except TypeError as err_mes:
            print(f"Got exception: {err_mes}")
        else:
            super().ingest(data)


class LogProcessor(DataProcessor):
    name = "Log Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            for dico in data:
                for elem in dico:
                    if not isinstance(elem, str):
                        return False
            return True
        elif isinstance(data, dict):
            for elem in data:
                if not isinstance(elem, str):
                    return False
            return True
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        try:
            if self.validate(data) is False:
                raise TypeError("Improper Log data")
        except TypeError as err_mes:
            print(f"Got exception: {err_mes}")
        else:
            if isinstance(data, list):
                for dico in data:
                    key = str(dico.get("log_level"))
                    val = str(dico.get("log_message"))
                    string = key + ": " + val
                    super().ingest(string)
            if isinstance(data, dict):
                key = str(data.get("log_level"))
                val = str(data.get("log_message"))
                string = key + ": " + val
                super().ingest(string)


class DataStream:
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for proc in self.processors:
            x = 0
            out_lst: list[TupData] = []
            while x < nb:
                out = proc.output()
                if out != (-1, ""):
                    out_lst.append(out)
                x += 1
            plugin.process_output(out_lst)
            del out_lst

    def process_stream(self, stream: list[Any]) -> None:
        for data in stream:
            valid = False
            for proc in self.processors:
                if proc.validate(data):
                    proc.ingest(data)
                    valid = True
                    break
            if not valid:
                print("DataStream error - Can't process element in", end="")
                print(f"stream : {data}")

    def print_processors_stats(self) -> None:
        print("\n== DataStream statistics ==")
        if len(self.processors) == 0:
            print("No processor found, no data")
        for proc in self.processors:
            print(f"{proc.name}: total {proc._count} item processed", end="")
            print(f", remaining {len(proc._tuples)} on processor")
        print()


if __name__ == "__main__":
    print("=== Code Nexus - Data Pipeline ===")

    print("\nInitialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()
    print("Registering processors\n")
    stream.register_processor(NumericProcessor())
    stream.register_processor(TextProcessor())
    stream.register_processor(LogProcessor())
    batch1 = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {
                "log_level": "WARNING",
                "log_message": "Telnet access! Use ssh instead",
            },
            {"log_level": "INFO", "log_message": "User wil is connected"},
        ],
        42,
        ["Hi", "five"],
    ]
    print(f"Send first batch of data on stream: {batch1}")
    stream.process_stream(batch1)
    stream.print_processors_stats()
    print("Send 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, CsvExportPlugin())
    stream.print_processors_stats()
    batch2 = [
        21,
        ["I love AI", "LLMs are wonderful", "Stay healthy"],
        [
            {"log_level": "ERROR", "log_message": "500 server crash"},
            {
                "log_level": "NOTICE",
                "log_message": "Certificate expires in 10 days",
            },
        ],
        [32, 42, 64, 84, 128, 168],
        "World hello",
    ]
    print(f"Send another batch of data: {batch2}")
    stream.process_stream(batch2)
    stream.print_processors_stats()
    print("Send 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, JsonExportPlugin())
    stream.print_processors_stats()
