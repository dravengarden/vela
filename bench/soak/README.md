# Soak benchmark (`just bench-soak`)

The other benchmarks measure throughput on fresh stores. This one measures what
Vela costs on a host that has run for weeks and does little: a store with many
small old segments, one busy scrape target whose series keep changing, and a
journal that always has something new. It runs `vela serve` and `vela pull`
from one binary for ten minutes or more and fails when a check fails. Linux
only, and not part of `just check`.

```bash
nix develop -c just bench-soak "$(mktemp -d -p "${TMPDIR:-/tmp}")"
nix develop -c just bench-soak /path/to/scratch --minutes 60 --vela /path/to/vela
```

| Check | Fails when |
| --- | --- |
| `scrapes` | a scrape takes longer to deliver than its interval, so that others are skipped |
| `series_refused` | series that ended still count against `max_series` |
| `journal_reads` | `vela pull` starts `journalctl` again and again |
| `read_of_store` | maintenance or statistics read old segments again |
| `server_cpu` | the server is busy although little arrives |
| `restart` | a restarted server takes long to answer |
| `inspection` | `vela metrics cardinality` is refused with the default limits |

`read_of_store` counts bytes passed to `read`, so the page cache does not hide
them. What arrives on the socket is not in it. `max_series` is below the number of series of the whole run and
above those that are live at one time.

The limits are coarse, to find a fault of this kind and not a small regression.
The JSON on stdout also has the peak memory, the bytes written and the retained
gaps. The scratch directory is removed when it ends.
