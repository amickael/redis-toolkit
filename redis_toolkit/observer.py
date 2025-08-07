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
        key_depth=0,
        key_pattern: re.Pattern | None = None,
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

        self.key_depth = key_depth
        self.key_pattern = key_pattern
        self.key_sep = key_sep

        self.key_count: dict[str, int] = defaultdict(int)
        self.payload_size: dict[str, int] = defaultdict(int)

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
            if self.key_pattern:
                if not (match := self.key_pattern.search(key)):
                    continue
                key_prefix = match.group()
            elif self.key_depth > 0:
                key_parts = key.split(self.key_sep)
                key_prefix = self.key_sep.join(
                    key_parts[0 : min(self.key_depth, len(key_parts))]
                )
            else:
                key_prefix = key

            qual_key = f'{cmd} {key_prefix}'
            self.key_count[qual_key] += 1
            self.payload_size[qual_key] += len(payload.encode())

    def reset_stats(self):
        self.key_count = defaultdict(int)
        self.payload_size = defaultdict(int)
        self.start_ts = self.last_ts

    def start(self):
        self.watcher.start()
        self.start_ts = time.monotonic()
        while not self.stop.is_set():
            self.last_ts = time.monotonic()
            yield self.key_count, self.payload_size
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
    help='Sort column, zero indexed',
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
    help='Update interval',
)
@click.option(
    '--window', '-w', default=0, help='Rolling window, reset statistics every n seconds'
)
@click.option(
    '--incl-flags',
    '-I',
    default='',
    help='Only display commands that match at least one flag, comma separated',
)
@click.option(
    '--excl-flags',
    '-X',
    default='',
    help='Exclude commands that match any flag, comma separated',
)
@click.option(
    '--key-depth',
    '-d',
    default=0,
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
    default='',
    help='Only display keys which match regex pattern',
)
def observe(
    url: str,
    sort: int,
    reverse: bool,
    interval: int,
    window: int,
    incl_flags: str,
    excl_flags: str,
    key_depth: int,
    key_sep: str,
    key_pattern: str,
):
    observer = RedisObserver(
        url=url,
        interval=interval,
        window=window,
        incl_flags=[i for i in incl_flags.split(',') if i],
        excl_flags=[i for i in excl_flags.split(',') if i],
        key_depth=key_depth,
        key_pattern=re.compile(key_pattern) if key_pattern else None,
        key_sep=key_sep,
    )

    def generate_table(data: tuple[dict, dict]):
        table = Table()
        table.add_column('Command')
        table.add_column('Key')
        table.add_column('Flags')
        table.add_column('Op/s')
        table.add_column('Byte/s')

        key_count, payload_size = data
        rows = []
        for qual_key, count in key_count.items():
            command, key = qual_key.split(' ', maxsplit=1)
            rows.append(
                (
                    command,
                    key,
                    ', '.join(observer.commands[command]['flags']),
                    count / observer.elapsed,
                    payload_size[qual_key] / observer.elapsed,
                )
            )
        for row in sorted(rows, key=itemgetter(sort), reverse=reverse):
            fmt_row = []
            for item in row:
                if isinstance(item, float):
                    item = f'{item:.2f}'
                elif isinstance(item, int):
                    item = str(item)
                fmt_row.append(item)
            table.add_row(*fmt_row)
        return table

    with Live(generate_table(({}, {}))) as live:
        for d in observer.start():
            if not all(d):
                continue
            live.update(generate_table(d))
