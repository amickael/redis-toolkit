import re
import signal
import threading
import time
import typing as t
from collections import defaultdict
from operator import itemgetter

import click
import redis
from redis.exceptions import ConnectionError, ResponseError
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
    SKIP_FLAGS = {'admin', 'skip_monitor'}

    def __init__(
        self,
        host='127.0.0.1',
        port=6379,
        db=0,
        password: str | None = None,
        *,
        url: str | None = None,
        interval=1,
        window=0,
        incl_flags: t.Iterable[str] | None = None,
        excl_flags: t.Iterable[str] | None = None,
        incl_pattern: t.Iterable[re.Pattern] | None = None,
        excl_pattern: t.Iterable[re.Pattern] | None = None,
        key_depth=0,
        key_pattern: t.Iterable[re.Pattern] | None = None,
        key_sep=':',
    ):
        if url:
            self.redis = redis.from_url(url)
        else:
            self.redis = redis.Redis(host, port, db, password)
        self.commands = {k.upper(): v for k, v in self.redis.command().items()}

        self.interval = interval
        self.window = window

        self.start_ts = 0
        self.last_ts = self.start_ts

        self.incl_flags = set(incl_flags or [])
        self.excl_flags = set(excl_flags or [])
        self.incl_pattern = incl_pattern or []
        self.excl_pattern = excl_pattern or []

        self.key_depth = key_depth
        self.key_pattern = key_pattern or []
        self.key_sep = key_sep

        self.key_count: dict[str, int] = defaultdict(int)
        self.payload_size: dict[str, int] = defaultdict(int)
        self.key_examples: dict[str, str] = defaultdict(str)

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

    def is_key_valid(self, key: str) -> bool:
        for pattern in self.excl_pattern:
            if pattern.search(key):
                return False
        if self.incl_pattern and not any(
            pattern.search(key) for pattern in self.incl_pattern
        ):
            return False
        return True

    def handle_event(self, event: RedisRequest):
        if event['command'].upper().startswith('COMMAND '):
            return
        try:
            cmd, payload = event['command'].split(' ', maxsplit=1)
        except ValueError:
            return
        cmd = cmd.upper()
        try:
            cmd_info = self.commands[cmd]
        except KeyError:
            return
        cmd_flags = set(cmd_info['flags'])
        if self.SKIP_FLAGS.intersection(cmd_flags):
            return
        if self.excl_flags and self.excl_flags.intersection(cmd_flags):
            return
        if self.incl_flags and not self.incl_flags.intersection(cmd_flags):
            return
        try:
            keys: t.Iterable[str] = self.redis.command_getkeys(
                *event['command'].split(' ')
            )
        except ResponseError:
            return
        for key in keys:
            if not self.is_key_valid(key):
                continue

            prefixes = []
            if self.key_pattern:
                for pattern in self.key_pattern:
                    if not pattern.search(key):
                        continue
                    prefixes.append(pattern.pattern)
            elif self.key_depth > 0:
                key_parts = key.split(self.key_sep)
                prefixes.append(
                    self.key_sep.join(
                        key_parts[0 : min(self.key_depth, len(key_parts))]
                    )
                )
            else:
                prefixes.append(key)

            for prefix in prefixes:
                qual_key = f'{cmd} {prefix}'
                if not self.key_examples[qual_key]:
                    self.key_examples[qual_key] = key
                self.key_count[qual_key] += 1
                self.payload_size[qual_key] += len(payload.encode())

    def reset_stats(self):
        self.key_count = defaultdict(int)
        self.payload_size = defaultdict(int)
        self.key_examples = defaultdict(str)
        self.start_ts = self.last_ts

    def start(self):
        self.watcher.start()
        self.start_ts = time.monotonic()
        while not self.stop.is_set():
            self.last_ts = time.monotonic()
            yield self.key_count, self.payload_size, self.key_examples
            self.stop.wait(self.interval)
            if 0 < self.window <= self.elapsed:
                self.reset_stats()
        self.watcher.join()

    def terminate(self, *args, **kwargs):
        self.stop.set()
        self.redis.connection_pool.disconnect()


########################################################################################################################
# COMMANDS
########################################################################################################################
@click.command()
@click.argument(
    'url',
    default='redis://127.0.0.1:6379/0',
)
@click.option(
    '--sort',
    '-s',
    default=0,
    help='Sort by column index, zero indexed. Negative values can be used to reference from right-to-left',
)
@click.option(
    '--reverse',
    '-r',
    is_flag=True,
    help='Reverse sort',
)
@click.option(
    "--interval",
    "-i",
    default=1,
    help='Update interval in seconds',
)
@click.option(
    "--limit",
    "-l",
    default=0,
    help='Limit number of displayed rows, 0 is infinite',
)
@click.option(
    '--window',
    '-w',
    default=0,
    help='Rolling window, reset statistics every n seconds',
)
@click.option(
    '--incl-flags',
    '-If',
    multiple=True,
    help='Only display commands that match at least one flag, may be specified multiple times',
)
@click.option(
    '--excl-flags',
    '-Xf',
    multiple=True,
    help='Exclude commands that match any flag, may be specified multiple times',
)
@click.option(
    '--incl-pattern',
    '-Ip',
    multiple=True,
    help='Only display keys that match the regex pattern, may be specified multiple times',
)
@click.option(
    '--excl-pattern',
    '-Xp',
    multiple=True,
    help='Exclude keys that match the regex pattern, may be specified multiple times',
)
@click.option(
    '--key-depth',
    '-d',
    default=1,
    help=(
        'Depth at which to group keys by prefix separated by --key-sep, 0 includes the full key. '
        'This option is ignored if --key-pattern is set.'
    ),
)
@click.option(
    '--key-sep',
    '-S',
    default=':',
    help='Key separator for --key-depth',
)
@click.option(
    '--key-pattern',
    '-p',
    multiple=True,
    help='Group keys by regex pattern, may be specified multiple times',
)
def observe(
    url: str,
    sort: int,
    reverse: bool,
    interval: int,
    limit: int,
    window: int,
    incl_flags: t.Iterable[str],
    excl_flags: t.Iterable[str],
    incl_pattern: t.Iterable[str],
    excl_pattern: t.Iterable[str],
    key_depth: int,
    key_sep: str,
    key_pattern: t.Iterable[str],
):
    observer = RedisObserver(
        url=url,
        interval=interval,
        window=window,
        incl_flags=incl_flags,
        excl_flags=excl_flags,
        incl_pattern=[re.compile(pattern) for pattern in incl_pattern],
        excl_pattern=[re.compile(pattern) for pattern in excl_pattern],
        key_depth=key_depth,
        key_pattern=[re.compile(pattern) for pattern in key_pattern],
        key_sep=key_sep,
    )

    def generate_table(data: tuple[dict, dict, dict]):
        table = Table()
        table.add_column('Command')
        table.add_column('Pattern' if key_pattern else 'Prefix')
        table.add_column('Example')
        table.add_column('Flags')
        table.add_column('Count')
        table.add_column('Op/s')
        table.add_column('Byte/s')

        key_count, payload_size, key_examples = data
        rows = []
        for qual_key, count in key_count.items():
            command, key = qual_key.split(' ', maxsplit=1)
            rows.append(
                (
                    command,
                    key,
                    key_examples[qual_key],
                    ', '.join(observer.commands[command]['flags']),
                    count,
                    count / observer.elapsed,
                    payload_size[qual_key] / observer.elapsed,
                )
            )

        for i, row in enumerate(
            sorted(
                rows,
                key=itemgetter(sort if sort >= 0 else len(table.columns) + sort),
                reverse=reverse,
            ),
            start=1,
        ):
            if 0 < limit < i:
                break
            fmt_row = []
            for item in row:
                if isinstance(item, float):
                    item = f'{item:.2f}'
                else:
                    item = str(item)
                fmt_row.append(item)
            table.add_row(*fmt_row)
        return table

    with Live(generate_table(({}, {}, {}))) as live:
        for d in observer.start():
            if not all(d):
                continue
            live.update(generate_table(d))
