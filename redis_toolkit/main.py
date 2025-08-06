import redis
import threading
from redis.exceptions import ResponseError
from dataclasses import dataclass
from collections import defaultdict
import typing as t


class RedisRequest(t.TypedDict):
    time: float
    db: int
    client_address: str
    client_port: str
    client_type: str
    command: str


@dataclass
class StatBin:
    command: str
    key_size: int
    payload_size: int
    count: int

    @property
    def avg_key_size(self) -> float:
        return self.key_size / self.count

    @property
    def avg_payload_size(self) -> float:
        return self.payload_size / self.count


class RedisObserver:
    def __init__(self):
        self.redis = redis.Redis()
        self.commands = {k.upper(): v for k, v in self.redis.command().items()}
        self.stats: dict[str, list[StatBin]] = defaultdict(list)
        self.watcher = threading.Thread(target=self.watch)
        self._stop = threading.Event()

    def watch(self):
        with self.redis.monitor() as monitor:
            for event in monitor.listen():
                if self._stop.is_set():
                    break
                self.handle_event(event)

    def handle_event(self, event: RedisRequest):
        if event["command"].upper().startswith("COMMAND "):
            return
        try:
            cmd, payload = event["command"].split(" ", maxsplit=1)
        except ValueError:
            return
        try:
            cmd_info = self.commands[cmd.upper()]
        except KeyError:
            return
        if "admin" in cmd_info["flags"]:
            return
        keys = self.redis.command_getkeys(*event["command"].split(" "))
        key_size = sum([len(i.encode("utf-8")) for i in keys])
        payload_size = len(payload.encode("utf-8")) - key_size
        print(cmd, keys, key_size, payload_size)

    def start(self):
        self.watcher.start()

    def stop(self):
        self._stop.set()
        try:
            self.watcher.join()
        except RuntimeError:
            pass


if __name__ == "__main__":
    r = RedisObserver()
    r.watch()
