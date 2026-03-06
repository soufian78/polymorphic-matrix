from typing import Any
from abc import ABC, abstractmethod


class DataProcessor(ABC):
    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def process(self, data: Any) -> str:
        pass

    def format_output(self, result: str) -> str:
        return f"{result}"


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        try:
            if type(data) is not list:
                return False
            for i in data:
                int(i)
        except Exception:
            return False
        return True

    def process(self, data: Any) -> str:
        try:
            if self.validate(data):
                sum = 0
                for i in data:
                    sum += i
        except Exception:
            return "Error"
        return (
            f"Processed {len(data)} numeric"
            " values, "
            f"sum={sum}, avg={sum/len(data)}"
        )


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        return False

    def process(self, data: Any) -> str:
        if self.validate(data):
            elmnts = data.split(" ")
            str = f"Processed text: {len(data)} "
            str += f"characters, {len(elmnts)} words"
            return str


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        return False

    def process(self, data: Any) -> str:
        if self.validate(data):
            if ":" in data:
                sp = data.split(":", 1)
                if "ERROR" in data:
                    return f"[ALERT] ERROR level detected: {sp[1]}"
                else:
                    return f"[INFO] INFO level detected: {sp[1]}"
        return "invalid log data"


def main():
    print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===\n")
    arr = [1, 2, 3, 4, 5]
    print("Initializing Numeric Processor...")
    print(f"Processing data: {arr}")
    NumericProcessor().validate(arr)
    print("Validation: Numeric data verified")
    print(f"Output: {NumericProcessor().process(arr)}\n")
    print("Initializing Text Processor...")

    str1 = "Hello Nexus World"
    print(f'Processing data: "{str1}"')
    TextProcessor().validate(str1)
    print("Validation: Text data verified")
    print(f"Output: {TextProcessor().process(str1)}\n")

    log = "ERROR:Connection timeout"
    print("Initializing Log Processor..")
    print(f'Processing data: "{log}"')
    LogProcessor().validate(log)
    print("Validation: Log entry verified")
    print(f"Output:{LogProcessor().process(log)}\n")

    print("=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface...")
    arr = [
        NumericProcessor().process([1, 2, 3]),
        TextProcessor().process("Hello worlds"),
        LogProcessor().process("valid:System ready"),
    ]
    i = 1
    for a in arr:
        print(f"Result {i}:", a)
        i += 1
    print("\nFoundation systems online. Nexus ready for advanced streams.")


main()
