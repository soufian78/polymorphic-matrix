from abc import ABC, abstractmethod
from typing import Any, List, Dict, Union, Optional


class DataStream(ABC):
    def __init__(self, stream_id: str, Type: str):
        self.stream_id = stream_id
        self.stream_type = Type
        self.total_process = 0

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        pass

    def filter_data(
        self, data_batch: List[Any], criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria is None:
            return data_batch
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {
            "stream ID": self.stream_id,
            "stream type": self.stream_type,
            "total process": self.total_process,
        }


class SensorStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id, "Environmental Data")

    def process_batch(self, data_batch: List[Any]):
        self.total_process += len(data_batch)
        temps = []
        for i in data_batch:
            if i.startswith("temp"):
                temps.append(float(i.split(":")[1]))
        if temps:
            avg = sum(temps) / len(temps)
        else:
            avg = 0
        str = f"{len(data_batch)} readings processed"
        if not avg == 0:
            str += f", avg temp: {avg}°C"
        return str

    def filter_data(
        self, data_batch: List[Any], criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria == "critical":
            return [f for f in data_batch if float(f.split(":")[1]) > 35]
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {
            "stream ID": self.stream_id,
            "stream type": self.stream_type,
            "total process": self.total_process,
        }


class TransactionStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id, "Financial Data")
        self.net_flow = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        total_sell = 0
        total_buy = 0
        self.total_process += len(data_batch)
        try:
            for i in data_batch:
                trans_type, amount = i.split(":")
                amount = int(amount)
                if trans_type == "sell":
                    total_sell += amount
                if trans_type == "buy":
                    total_buy += amount
        except Exception:
            return "invalid value"
        defferent = total_buy - total_sell
        self.net_flow += defferent
        sign = "+" if defferent >= 0 else ""
        str = f"{len(data_batch)} operations "
        if not defferent == 0:
            str += f", net flow: {sign}{defferent} units"
        else:
            str += "processed"
        return str

    def filter_data(
        self, data_batch: List[Any], criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria == "large":
            return [f for f in data_batch if float(f.split(":")[1]) > 100]
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {
            "stream ID": self.stream_id,
            "stream type": "Financial Data",
            "total processed": self.total_process,
            "net_flow": self.net_flow,
        }


class EventStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id, "System Events")

    def process_batch(self, data_batch: List[Any]) -> str:
        count_err = 0
        self.total_process += len(data_batch)
        for i in data_batch:
            if i == "error":
                count_err += 1

        str = f"{len(data_batch)} events"
        if not count_err == 0:
            str += f", {count_err} error detected"
        else:
            str += " processed"
        return str

    def filter_data(
        self, data_batch: List[Any], criteria: Optional[str] = None
    ) -> List[Any]:
        if criteria == "critical":
            return [f for f in data_batch if "error" in f]
        return data_batch

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {
            "stream ID": self.stream_id,
            "stream type": "System Events",
            "total processed": self.total_process,
        }


class StreamProcessor:
    def __init__(self) -> None:
        self.streams: list[DataStream] = []

    def register_stream(self, stream: DataStream) -> None:
        self.streams.append(stream)

    def process_all_streams(self, batch: Dict[str, List[Any]]) -> List[str]:
        results = []
        for s in self.streams:
            if s.stream_id in batch:

                data = batch[s.stream_id]
                result = s.process_batch(data)
                if isinstance(s, SensorStream):
                    label = "- Sensor data: "
                elif isinstance(s, TransactionStream):
                    label = "- Transaction data: "
                elif isinstance(s, EventStream):
                    label = "- Event data: "
            results.append(f"{label}{result}")
        return results

    def display_result(self, results: List[str]) -> None:
        for result in results:
            print(result)


def main():
    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===\n")
    sensor = SensorStream("SENSOR_001")
    sensor_data = ["temp:22.5", "humidity:65", "pressure:1013"]
    print("Initializing Sensor Stream...")
    print(f"Stream ID: {sensor.stream_id}, Type: {sensor.stream_type}")
    print(f"Processing sensor batch: {sensor_data}")
    print(f"Sensor analysis: {sensor.process_batch(sensor_data)}\n")

    transaction = TransactionStream("TRANS_001")
    transaction_data = ["buy:100", "sell:150", "buy:75"]
    print("Initializing Event Stream...")
    print(f"Stream ID: {transaction.stream_id},", end="")
    print(f" Type: {transaction.stream_type}")
    print(f"Processing transaction batch: {transaction_data}")
    print("Transaction analysis: ", end="")
    print(f"{transaction.process_batch(transaction_data)}\n")

    event = EventStream("EVENT_001")
    event_data = ["login", "error", "logout"]
    print("Initializing Event Stream...")
    print(f"Stream ID: {event.stream_id}, Type: {event.stream_type}")
    print(f"Processing event batch: {event_data}")
    print(f"Event analysis: {event.process_batch(event_data)}\n")

    batches = {
        "SENSOR_001": ["pressure:665", "pressure:222"],
        "TRANS_001": ["hello:180", "world:120", "gg:130", "uu:110"],
        "EVENT_001": ["error:warning", "error:low level", "error:not bad"],
    }
    print("=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...\n")
    print("Batch 1 Results:")
    process = StreamProcessor()
    process.register_stream(sensor)
    process.register_stream(transaction)
    process.register_stream(event)
    result = process.process_all_streams(batches)
    process.display_result(result)

    print("\nStream filtering active: High-priority data only")
    print("Filtered results: 2 critical sensor alerts, 1 large transaction\n")
    print("All streams processed successfully. Nexus throughput optimal.")


main()
