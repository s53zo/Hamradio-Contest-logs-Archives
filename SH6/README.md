# SH6 callsign indexes

[SH6](https://s53zo.github.io/SH6/index.html) uses these indexes to find contest
logs by callsign. Each of the 256 buckets (`00` through `ff`) is available in
two formats. **Existing clients can keep using the original URLs and SQL.**

| File | How to use it | Indexes |
| --- | --- | --- |
| `logs_XX.sqlite` | Open directly with SQLite. Use this version for existing integrations, HTTP range readers or frequent path lookups. | `idx_callsign`, unique `idx_path` |
| `logs_XX.sqlite.gz` | Download the whole file, decompress gzip once and open the resulting SQLite database read-only. Recommended for callsign searches over the network. | `idx_callsign` |

Both versions contain the same rows and all eight columns of the `logs` table.
The compressed copy omits the path index and compacts the database before
compression. Its decompressed bytes and internal row IDs can differ from the
original. Use `path` as the stable log identifier. Store the two files separately
if you need both. Never decompress over an original.

## Find the bucket

Trim whitespace and uppercase the callsign, encode it as UTF-8, compute CRC32
and take the low eight bits. Format that value as two lowercase hexadecimal
digits. For example, `S53ZO` maps to `83`. For portable calls, check each
stored spelling separately (for example `TK/S53F`, `TK_S53F` and `TK-S53F`).
Recompute the bucket for each spelling and deduplicate results by path.

## Download and query either format

This Python 3 example uses only the standard library. Set `compressed = False`
to use the original file. Each run uses a temporary directory.

```python
from contextlib import closing
import gzip
from pathlib import Path
import sqlite3
import tempfile
from urllib.request import urlopen
import zlib

call = "S53ZO".strip().upper()
bucket = zlib.crc32(call.encode("utf-8")) & 0xff
base = "https://raw.githubusercontent.com/s53zo/Hamradio-Contest-logs-Archives/main"
compressed = True
name = f"logs_{bucket:02x}.sqlite" + (".gz" if compressed else "")
with urlopen(f"{base}/SH6/{name}", timeout=30) as response:
    data = response.read()
if compressed:
    data = gzip.decompress(data)

with tempfile.TemporaryDirectory() as folder:
    db = Path(folder).resolve() / "lookup.sqlite"
    db.write_bytes(data)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        sql = """SELECT path, callsign, contest, year, mode, season, subcontest, detail
                 FROM logs WHERE callsign = ? ORDER BY year DESC, path"""
        for row in conn.execute(sql, (call,)):
            print(row)
```

The `path` column is relative to the archive root. To download a log, append
`/` and the URL-encoded path to `base`, preserving directory separators.
For a reproducible snapshot replace `main` in the base URL with a commit SHA.

Browsers can use `DecompressionStream('gzip')` before passing the bytes to
SQL.js. If the HTTP client already decoded the gzip body, open the SQLite
bytes directly. If gzip support is unavailable or a compressed download
fails validation, retry the same bucket using the original `.sqlite` URL.
