import re
import signal
import threading
import time
import typing as t
from collections import defaultdict

import click
import redis
from redis.exceptions import ConnectionError
from rich.live import Live
from rich.table import Table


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
        *,
        interval=1,
        window=0,
        incl_flags: t.Iterable[str] | None = None,
        excl_flags: t.Iterable[str] | None = None,
        key_depth=0,
        key_pattern: re.Pattern | None = None,
        key_sep=":",
    ):
        self.redis = redis.Redis()
        self.commands = {k.upper(): v for k, v in self.redis.command().items()}

        self.interval = interval
        self.window = window

        self.start_ts = 0
        self.last_ts = self.start_ts

        self.incl_flags = set(incl_flags or [])
        self.excl_flags = set(excl_flags or [])

        self.key_depth = key_depth
        self.key_pattern = key_pattern
        self.key_sep = key_sep

        self.key_count = defaultdict(int)
        self.key_size = defaultdict(int)
        self.payload_size = defaultdict(int)

        self.watcher = threading.Thread(target=self.watch)
        self.stop = threading.Event()

        signal.signal(signal.SIGINT, self.terminate)

    @property
    def elapsed(self) -> float:
        return self.last_ts - self.start_ts

    def watch(self):
        with self.redis.monitor() as monitor:
            try:
                for event in monitor.listen():
                    if self.stop.is_set():
                        break
                    self.handle_event(event)
            except ConnectionError:
                if not self.stop.is_set():
                    raise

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
        cmd_flags = set(cmd_info["flags"])
        if "admin" in cmd_flags:
            return
        if self.excl_flags and self.excl_flags.intersection(cmd_flags):
            return
        if self.incl_flags and not self.incl_flags.intersection(cmd_flags):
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

    def reset_stats(self):
        self.key_count = defaultdict(int)
        self.key_size = defaultdict(int)
        self.payload_size = defaultdict(int)
        self.start_ts = self.last_ts

    def start(self):
        self.watcher.start()
        self.start_ts = time.monotonic()
        while not self.stop.is_set():
            self.last_ts = time.monotonic()
            yield self.key_count, self.key_size, self.payload_size
            self.stop.wait(self.interval)
            if 0 < self.window <= self.elapsed:
                self.reset_stats()
        self.watcher.join()

    def terminate(self, *args, **kwargs):
        self.stop.set()
        self.redis.connection_pool.disconnect()


if __name__ == "__main__":
    r = RedisObserver(window=60, incl_flags=["readonly"])

    def generate_table(data: tuple[dict, dict, dict]):
        table = Table()
        table.add_column("Command")
        table.add_column("Key")
        table.add_column("Flags")
        table.add_column("Ops/s")
        table.add_column("Byte/s")

        key_count, key_size, payload_size = data
        for qual_key, count in key_count.items():
            command, key = qual_key.split(" ", maxsplit=1)
            ops = count / r.elapsed
            bps = payload_size[qual_key] / r.elapsed
            table.add_row(
                command,
                key,
                ", ".join(r.commands[command]["flags"]),
                f"{ops:.2f}",
                f"{bps:.2f}",
            )

        return table

    with Live(generate_table(({}, {}, {}))) as live:
        for d in r.start():
            if not all(d):
                continue
            live.update(generate_table(d))
