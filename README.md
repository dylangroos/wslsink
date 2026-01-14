# wslsink

Fast, low-level file sync daemon for WSL to Windows.

Mirrors a directory from WSL to your Windows filesystem in real-time using inotify. Built for syncing Obsidian vaults, markdown notes, or any files that need to be accessible from Windows programs that can't reach into WSL.

## Install

```bash
go build
```

## Usage

```bash
# Watch and sync (daemon mode)
./wslsink -src ~/vault -dst /mnt/c/Users/You/vault

# One-time sync
./wslsink -src ~/vault -dst /mnt/c/Users/You/vault -initial

# Verbose output
./wslsink -src ~/vault -dst /mnt/c/Users/You/vault -v

# Dry run
./wslsink -src ~/vault -dst /mnt/c/Users/You/vault -dry-run -v
```

## Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-src` | required | Source directory in WSL |
| `-dst` | required | Destination on Windows mount |
| `-debounce` | 100 | Debounce interval in ms |
| `-v` | false | Verbose output |
| `-dry-run` | false | Show what would sync |
| `-initial` | false | Sync once and exit |

## How it works

1. Initial full sync on startup
2. Watches source tree with inotify (via fsnotify)
3. Debounces rapid events (100ms window)
4. Mirrors changes: creates, updates, deletes

Ctrl+C for clean shutdown.

## License

MIT
