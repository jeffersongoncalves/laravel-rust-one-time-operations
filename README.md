![Laravel Rust One-Time Operations](banners/laravel-rust-one-time-operations.png)

# Laravel Rust One-Time Operations

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-rust-one-time-operations?style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-one-time-operations/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-rust-one-time-operations/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-one-time-operations/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-rust-one-time-operations?style=flat-square)](LICENSE.md)

Code that runs once per environment, after a deploy, in a [Laravel for Rust](https://laravel.com/rust/docs) app: data fixes, backfills, seeding new settings. Each operation runs once, in name order, inline or on the queue, and an `operations` table records what already ran.

A Rust take on [timokoerber/laravel-one-time-operations](https://github.com/TimoKoerber/laravel-one-time-operations), the base of [filament-one-time-operations](https://github.com/jeffersongoncalves/filament-one-time-operations). Same design as [laravel-go-one-time-operations](https://github.com/jeffersongoncalves/laravel-go-one-time-operations).

> Laravel for Rust is in beta (0.x). This crate follows it and may break with it until 1.0.

## Installation

```toml
[dependencies]
jeffersongoncalves-laravel-rust-one-time-operations = "0.1"
```

Rust has no operation files to discover: list the operations in code. Name them like migrations, the name sets the order.

```rust
use laravel_rust_one_time_operations::{OneTimeOperationsServiceProvider, Operation};

providers.add(
    OneTimeOperationsServiceProvider::new()
        .operation(Operation::new("2026_12_12_120000_backfill_slugs", async || {
            // ...
            Ok(())
        }))
        .operation(Operation::new("2026_12_13_090000_seed_plans", seed_plans).sync().tag("deploy")),
);
```

| Env | Default | |
|---|---|---|
| `ONE_TIME_OPERATIONS_QUEUE_CONNECTION` | the app's | connection of queued operations |
| `ONE_TIME_OPERATIONS_QUEUE` | the connection's | queue of queued operations (`.on_queue(..)` per operation) |

## Usage

```bash
operations:process                 # run the pending operations
operations:process 2026_12_12_...  # run this one, even if it already ran
operations:process --sync          # everything inline (--async: everything queued)
operations:process --tag=deploy    # only pending operations with these tags
operations:process --test          # run without recording
operations:show pending processed  # list operations and their status
```

Operations are queued (job `one-time-operations.process`) unless `.sync()`, as in PHP. An inline operation is recorded after it succeeds, so a failed one stays pending; a queued one is recorded when it's dispatched. `process` stops at the first error.

The same from code:

```rust
use laravel_rust_one_time_operations::{Options, Status, process, states};

process(&Options { tags: vec!["deploy".into()], ..Options::default() }).await?;
for state in states().await? { /* name, Status::Pending | Processed | Disposed, record */ }
```

A recorded operation that's no longer listed shows as `disposed`.

## Differences from the PHP package

- Operations are listed in code, not discovered from files; no `operations:make`.
- Errors come back as `Err`.

## Testing

```bash
cargo test
```

## License

MIT. See [LICENSE.md](LICENSE.md).
