# wslsink

Bidirectional real-time file sync between two directories.

## Usage

```bash
go build
./wslsink -src ~/notes -dst /mnt/c/Users/You/notes
```

Changes in either directory sync to the other. Ctrl+C to stop.

## Options

| Flag | Default | Description |
|------|---------|-------------|
| `-src` | (required) | First directory to sync |
| `-dst` | (required) | Second directory to sync |
| `-debounce` | 100 | Debounce interval in ms |
| `-guard-ttl` | 500 | Loop prevention TTL in ms |
| `-v` | false | Verbose output |
| `-dry-run` | false | Show what would sync without syncing |
| `-initial` | false | Run initial sync only, no watching |

## Conflict Resolution

When the same file exists in both directories with different content, the file with the most recent modification time wins (last-write-wins).

## Deletions

Deleting a file on one side removes it from the other side as well.
