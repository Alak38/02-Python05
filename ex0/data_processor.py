#!/usr/bin/python3

from abc import ABC, abstractmethod
from typing import Any
import typing

class DataProcessor(ABC):
    def __init__(self) -> None:
        self._tuples: list[tuple] = []
        self._rank: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        if isinstance(data, list):
            for elem in data:
                tup: tuple[int, str] = (self._rank, str(elem))
                self._tuples.append(tup)
                self._rank += 1
        else:
            tup = (self._rank, str(data))
            self._tuples.append(tup)
            self._rank += 1

    def output(self) -> tuple[int, str]:
        # if len(self._tuples) == 0
        #     tup: tuple[int, str] = tuple(-1, "")
        #     return tup
        result = tuple(self._tuples[0])
        self._tuples.pop(0)
        return result

class NumericProcessor(DataProcessor):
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
        new_list: lst = []
        try:
            if self.validate(data) is False:
                raise TypeError ("Improper numeric data")
        except TypeError as err_mes:
            print(f"Got exception: {err_mes}")
            return
        else:
            super().ingest(data)


class TextProcessor(DataProcessor):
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
                raise TypeError ("Improper Text data")
        except TypeError as err_mes:
            print(f"Got exception: {err_mes}")
        else:
            super().ingest(data)

class logProcessor(DataProcessor):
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
            data: dict[str : str] | list [dict]
            ) -> None:
        try:
            if self.validate(data) is False:
                raise TypeError ("Improper Log data")
        except TypeError as err_mes:
            print(f"Got exception: {err_mes}")
        else:
            if isinstance(data, list):
                for dico in data:
                    key = dico.get("log_level")
                    val = dico.get("log_message")
                    string = key + ": " + val
                    super().ingest(string)
            if isinstance(data, dict):
                key = str(data.get("log_level"))
                val = str(data.get("log_message"))
                string = key + ": " + val
                super().ingest(string)


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===")

    print("\nTesting Numeric Processor...")
    num = NumericProcessor()
    inp = 42
    print(f"Trying to validate input '{inp}': {num.validate(inp)}")
    float_lst:list = [4.5, 2.3, 44.4, 213.0]
    inp = float_lst
    print(f"Trying to validate input '{inp}': {num.validate(inp)}")
    inp = True
    print(f"Trying to validate input '{inp}': {num.validate(inp)}")
    inp = "Hello"
    print(f"Trying to validate input '{inp}': {num.validate(inp)}")
    print(f"Test ingestion of string '{inp}' without prior validation:")
    num.ingest(inp)
    print(f"Processing data: {float_lst}")
    num.ingest(float_lst)
    print("Extracting 3 values...")
    rank, value = num.output()
    print(f"Numeric value {rank}: {value}")
    rank, value = num.output()
    print(f"Numeric value {rank}: {value}")
    rank, value = num.output()
    print(f"Numeric value {rank}: {value}")

    print("\nTesting Text Processor...")
    txt = TextProcessor()
    str_lst: list = ["Salut", "yo", "les", "zozos"]
    inp = 42
    print(f"Trying to validate input '{inp}': {txt.validate(inp)}")
    inp = "comment va?"
    print(f"Trying to validate input '{inp}': {txt.validate(inp)}")
    print(f"Processing data: {str_lst}")
    txt.ingest(str_lst)
    print("Extracting 1 value...")
    rank, value = txt.output()
    print(f"Text value {rank}: {value}")

    print("\nTesting Log Processor...")
    log = logProcessor()
    l_lv = "log_level"
    l_ms = "log_message"
    log_lst: list = [{f'{l_lv}': 'NOTICE', f'{l_ms}': 'Connection to server'}\
            , {f'{l_lv}': 'ERROR', f'{l_ms}': 'Unauthorized access!!'}]
    inp = "Hello"
    print(f"Trying to validate input '{inp}': {log.validate(inp)}")
    inp = log_lst[0]
    print(f"Trying to validate input '{inp}': {log.validate(inp)}")
    inp = log_lst
    print(f"Trying to validate input '{inp}': {log.validate(inp)}")
    log.ingest(log_lst)
    log.ingest(log_lst[0])
    print(f"Processing data: {log_lst}{log_lst[0]}")
    print("Extracting 2 values...")
    rank, value = log.output()
    print(f"Log entry {rank}: {value}")
    rank, value = log.output()
    print(f"Log entry {rank}: {value}")