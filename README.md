# Redis Toolkit

A command line toolkit for inspecting Redis. It currently has one command, `observe`, which shows a live table of the commands and keys a Redis server is handling.

## Features

- Live view of command count, operations per second, and bytes per second
- Groups keys by prefix or by regex pattern
- Filters by command flag (e.g. `write`) or by key pattern
- Sorts by any column, with an optional row limit

## Installation

Requires Python 3.13+ and [uv](https://docs.astral.sh/uv/).

```bash
uv tool install git+ssh://git@github.com/amickael/redis-toolkit.git
```

## Usage

```bash
redis-toolkit observe [OPTIONS] [URL]
```

`URL` defaults to `redis://127.0.0.1:6379/0`. Press `Ctrl+C` to stop.

> **Warning:** `observe` uses the Redis [`MONITOR`](https://redis.io/docs/latest/commands/monitor/) command, which can noticeably reduce server throughput. It also sends an extra `COMMAND GETKEYS` request for each command that passes the flag filters. Take care when running it against a busy production server.

### Examples

```bash
# Show the 20 busiest key prefixes, sorted by operations per second
redis-toolkit observe -s 5 -r -l 20

# Only show write commands, grouped by the first two parts of the key
redis-toolkit observe -If write -d 2 redis://my-host:6379/0

# Only show keys starting with "session:", and reset the statistics every 60 seconds
redis-toolkit observe -Ip '^session:' -w 60

# Group keys by regex pattern instead of prefix
redis-toolkit observe -p '^user:\d+:profile' -p '^user:\d+:settings'
```

### Example output

Group keys by their first two parts, with the busiest groups at the top:

```
$ redis-toolkit observe -s 5 -r -d 2 redis://my-host:6379/0
┏━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━┳━━━━━━┳━━━━━━━━┓
┃ Command ┃ Prefix         ┃ Example             ┃ Flags                ┃ Count ┃ Op/s ┃ Byte/s ┃
┡━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━╇━━━━━━╇━━━━━━━━┩
│ GET     │ user:profile   │ user:profile:1001   │ readonly, fast       │ 48    │ 5.32 │ 90.39  │
│ INCR    │ rate_limit:api │ rate_limit:api:1002 │ write, denyoom, fast │ 24    │ 2.66 │ 50.51  │
│ SET     │ session:web    │ session:web:1003    │ write, denyoom       │ 16    │ 1.77 │ 65.58  │
│ RPUSH   │ queue:emails   │ queue:emails        │ write, denyoom, fast │ 12    │ 1.33 │ 37.22  │
│ HGETALL │ cart:items     │ cart:items:1008     │ readonly             │ 6     │ 0.66 │ 9.97   │
└─────────┴────────────────┴─────────────────────┴──────────────────────┴───────┴──────┴────────┘
```

### Options

| Option                 | Default | Description                                                                                             |
|------------------------|---------|---------------------------------------------------------------------------------------------------------|
| `-s`, `--sort`         | `0`     | Column to sort by, starting from `0`. Negative values count from the right.                             |
| `-r`, `--reverse`      |         | Reverse the sort order.                                                                                 |
| `-i`, `--interval`     | `1`     | Seconds between updates.                                                                                |
| `-l`, `--limit`        | `0`     | Maximum number of rows to show. `0` shows all rows.                                                     |
| `-w`, `--window`       | `0`     | Reset statistics every n seconds. `0` never resets.                                                     |
| `-If`, `--incl-flags`  |         | Only show commands with at least one of these flags. Repeatable.                                        |
| `-Xf`, `--excl-flags`  |         | Hide commands with any of these flags. Repeatable.                                                      |
| `-Ip`, `--incl-pattern` |         | Only show keys matching at least one of these regex patterns. Repeatable.                               |
| `-Xp`, `--excl-pattern` |         | Hide keys matching any of these regex patterns. Repeatable.                                             |
| `-d`, `--key-depth`    | `1`     | Number of key parts to group by. `0` uses the full key. Ignored if `--key-pattern` is set.              |
| `-S`, `--key-sep`      | `:`     | Separator used to split keys for `--key-depth`.                                                         |
| `-p`, `--key-pattern`  |         | Group keys by regex pattern. Keys that match no pattern are hidden. Repeatable.                         |

### Columns

| Index | Column                | Description                                                     |
|-------|-----------------------|-----------------------------------------------------------------|
| `0`   | `Command`             | Redis command name                                              |
| `1`   | `Prefix` or `Pattern` | Key group, `Pattern` when `--key-pattern` is set                |
| `2`   | `Example`             | First key seen in the group                                     |
| `3`   | `Flags`               | Redis [command flags](https://redis.io/docs/latest/commands/command/#flags) |
| `4`   | `Count`               | Number of times the command was seen                            |
| `5`   | `Op/s`                | Average operations per second                                   |
| `6`   | `Byte/s`              | Average size of command arguments per second, excluding replies |

Commands without keys and commands flagged `admin` or `skip_monitor` are not shown.

## Development

```bash
git clone git@github.com:amickael/redis-toolkit.git
cd redis-toolkit
uv sync
uv run redis-toolkit --help
```

Format and type check:

```bash
uv run isort .
uv run black .
uv run mypy -p redis_toolkit
```
