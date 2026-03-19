# twicheck

Async checker for Twitter/X `auth_token` accounts using `tweepy-self`.

## What it does

- Checks account status with `Client.establish_status()`.
- `alive = true` only for `GOOD` status.
- Saves all attempts and final results to SQLite.
- Works in parallel with configurable concurrency.
- Supports up to 3 retries for temporary failures.
- Supports sticky proxy pool from `proxy.txt` with proxy precheck.

## Why the checker is safe by default

It explicitly uses:

- `update_account_info_on_startup = false` (no extra startup requests)
- `wait_on_rate_limit = false` (no built-in long sleep)
- `auto_relogin = false` (no relogin flow)

So each attempt is a single targeted status request.

## Files

- `checker.toml` - main config
- `twitters.txt` - input tokens (one token per line)
- `proxy.txt` - sticky proxy pool (one proxy URL per line)
- `twicheck.db` - SQLite database with runs, attempts, proxy observations

If `twitters.txt` exists and `check_only_file_if_exists = true`, checker processes only tokens from this file.
If `twitters.txt` does not exist, checker processes all accounts stored in DB.

## Install

```bash
pip install -e .
```

## Run

```bash
python main.py --config checker.toml
```

or

```bash
twicheck --config checker.toml
```

## twitters.txt format

```text
aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
```

## proxy.txt format

```text
http://user:pass@host:port
http://user:pass@host:port
```

## Final statuses

From `tweepy-self`:

- `GOOD` -> alive
- `BAD_TOKEN`, `SUSPENDED`, `LOCKED`, `CONSENT_LOCKED`, `NOT_FOUND` -> not alive
- `UNKNOWN` -> technical check failure after retries

## Database tables

- `accounts`
- `runs`
- `attempts`
- `check_results`
- `current_proxy_assignments`
- `proxy_observations`
