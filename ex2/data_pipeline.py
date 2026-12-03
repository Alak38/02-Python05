#!/usr/bin/python3

from abc import ABC, abstractmethod
from typing import Any, Protocol

class ExportPlugin(Protocol):
    def __init__(self)-> None:
        pass

    def process_output(self, data: list[tuple[int, str]]) -> None:
        pass

class DataProcessor(ABC):
    def __init__(self) -> None:
        self._tuples: list[tuple[int, str]] = []
        self._rank: int = 0
        self._count: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        ...

    @abstractmethod
    def ingest(self, data: Any) -> None:
        if isinstance(data, list):
            for elem in data:
                tup: tuple[int, str] = (self._rank, str(elem))
                self._tuples.append(tup)
                self._rank += 1
                self._count += 1
        else:
            tup = (self._rank, str(data))
            self._tuples.append(tup)
            self._rank += 1
            self._count += 1

    def output(self) -> tuple[int, str]:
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
                if not isinstance(elem, float)\
                        and not isinstance(elem, int):
                    return False
            return True
        elif isinstance(data, float) or isinstance(data, int):
            return True
        return False

    def ingest(
            self,
            data: float | int | list[float | int]
            ) -> None:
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

    def ingest(
            self,
            data: str | list[str]
            ) -> None:
        try:
            if self.validate(data) is False:
                raise TypeError("Improper Text data")
        except TypeError as err_mes:
            print(f"Got exception: {err_mes}")
        else:
            super().ingest(data)


class logProcessor(DataProcessor):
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

    def ingest(
            self,
            data: dict[str, str] | list[dict[str, str]]
            ) -> None:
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


class DataStream():
    def __init__(self) -> None:
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        pass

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
        print("== DataStream statistics ==")
        if len(self.processors) == 0:
            print("No processor found, no data")
        for proc in self.processors:
            print(f"{proc.name}: total {proc._count} item processed", end="")
            print(f", remaining {len(proc._tuples)} on processor")



if __name__ == "__main__":
    print("=== Code Nexus - Data stream ===")

    print("\nInitialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()
    print(f"\nRegistering Numeric Processor\n")
    num = NumericProcessor()
    stream.register_processor(num)
    batch: list[Any] = ['Hello world', [3.14, -1, 2.71], [{'log_level': 
         'WARNING', 'log_message': 'Telnet access! Use ssh instead'}, 
         {'log_level':'INFO','log_message': 'User wil is connected'}],
         42, ['Hi', 'five']]
    print(f"Send first batch of data on stream: {batch}\n")
    stream.process_stream(batch)
    stream.print_processors_stats()
    print("\nRegistering other data processors")
    txt = TextProcessor()
    log = logProcessor()
    stream.register_processor(txt)
    stream.register_processor(log)
    print("Send the same batch again")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("Consume some elements from the data processors:", end="")
    print(" Numeric 3, Text 2, Log 1")
    for x in range(3):
        num.output()
    for x in range(2):
        txt.output()
    for x in range(1):
        log.output()
    stream.print_processors_stats()