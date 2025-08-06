import redis
import threading
from redis.exceptions import ResponseError
from collections import defaultdict
import typing as t
import re
import signal


class RedisRequest(t.TypedDict):
    time: float
    db: int
    client_address: str
    client_port: str
    client_type: str
    command: str


class RedisObserver:
    def __init__(
        self,
        interval=1,
        key_depth=0,
        key_pattern: re.Pattern | None = None,
        key_sep=":",
    ):
        self.redis = redis.Redis()
        self.commands = {k.upper(): v for k, v in self.redis.command().items()}
        self.interval = interval

        self.key_depth = key_depth
        self.key_pattern = key_pattern
        self.key_sep = key_sep

        self.key_count = defaultdict(int)
        self.key_size = defaultdict(int)
        self.payload_size = defaultdict(int)

        self.watcher = threading.Thread(target=self.watch)
        self.stop = threading.Event()

        signal.signal(signal.SIGINT, self.terminate)

    def watch(self):
        with self.redis.monitor() as monitor:
            for event in monitor.listen():
                if self.stop.is_set():
                    break
                self.handle_event(event)

    def handle_event(self, event: RedisRequest):
        if event["command"].upper().startswith("COMMAND "):
            return
        try:
            cmd, payload = event["command"].split(" ", maxsplit=1)
        except ValueError:
            return
        cmd = cmd.upper()
        try:
            cmd_info = self.commands[cmd]
        except KeyError:
            return
        if "admin" in cmd_info["flags"]:
            return
        keys: t.Iterable[str] = self.redis.command_getkeys(*event["command"].split(" "))
        for key in keys:
            if self.key_depth > 0:
                key_parts = key.split(self.key_sep)
                key_prefix = self.key_sep.join(
                    key_parts[0 : min(self.key_depth, len(key_parts) - 1)]
                )
            else:
                key_prefix = key

            qual_key = f"{cmd} {key_prefix}"
            self.key_count[qual_key] += 1
            self.key_size[qual_key] += len(key.encode())
            self.payload_size[qual_key] += len(payload.replace(key + " ", "").encode())

    def start(self):
        self.watcher.start()
        while not self.stop.is_set():
            yield self.key_count, self.key_size, self.payload_size
            self.stop.wait(self.interval)
        self.watcher.join()

    def terminate(self, *args, **kwargs):
        self.stop.set()


if __name__ == "__main__":
    r = RedisObserver()
    for i in r.start():
        print(i)
