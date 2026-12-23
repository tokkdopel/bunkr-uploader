# Bunkr Uploader

Upload files and folders to Bunkr from the command line. Run the same command
again to pick up where you left off. The uploader checks the destination
before sending files and leaves existing uploads in place.

## Features

- **Album uploads.** Use the folder name, specify an album name or ID,
  or upload without an album. Include subfolders with `--recurse`.
- **One-way sync.** Skip remote matches by filename and size, and compare
  same-size local files by content to avoid uploading duplicate copies.
- **Large files.** Upload in parallel or one file at a time. The uploader
  splits large files into chunks and reduces chunk size after HTTP 413.
- **Recovery.** Switch servers after HTTP 502 when safe, avoid servers with
  recurring failures and check pending uploads before retrying.
- **Verification.** Follow active transfers in the terminal, see which files
  reached the destination and find individual links in the JSONL results.

![Live upload panel with two transfers and recent activity](assets/upload-panel.png)

The panel adapts to your terminal and shows when pending uploads will be checked.
The final summary separates accepted uploads from verified files. Total size and
average speed count verified bytes once, including retry time in the average.
For batches, open the JSONL file shown at the end to find individual links.

## Installation

You need Python 3.11 or later, pip and Git. Install Bunkr Uploader from GitHub.

```shell
python -m pip install "git+https://github.com/tokkdopel/bunkr-uploader.git@master"
bunkr upload --help
```

## Updating

Use the same Python environment you used for installation. This command
reinstalls the latest code from `master` and its dependencies, even when
the package version is unchanged.

```shell
python -m pip install --upgrade --force-reinstall "git+https://github.com/tokkdopel/bunkr-uploader.git@master"
```

## Usage

In Windows Command Prompt (CMD), set your Bunkr API token once per session.
Replace `YOUR_TOKEN` with your own token.

```bat
set "BUNKR_TOKEN=YOUR_TOKEN"
```

**Upload a single file** without assigning it to an album.

```bat
bunkr upload "D:\Photos\sunset.jpg"
```

**Upload a folder** to an album. Bunkr Uploader creates the album if it
doesn't exist. By default, it reads only files directly inside the folder.

```bat
bunkr upload -n "Summer trip" "D:\Photos\Summer trip"
```

To target an existing album by its numeric dashboard ID, replace `-n "Summer trip"`
with `-a 123456`. If the ID is missing from your account, the upload stops.

**Use the folder name** with `--auto-album`. This creates or reuses the album
`Summer trip`. With `--recurse`, files from all subfolders go into that same album.

```bat
bunkr upload --auto-album --recurse "D:\Photos\Summer trip"
```

**Include subfolders** in the same album with `--recurse`. This example runs
two uploads at a time and waits three seconds between failed attempts.

```bat
bunkr upload -n "Summer trip" --recurse -c 2 --retries 5 --chunk-retries 5 --delay 3 "D:\Photos\Summer trip"
```

### Adaptive concurrency (experimental)

Omit `-c` to start with two parallel uploads. On longer batches, the uploader
tries three slots for mostly direct uploads or one for mostly chunked uploads.
It compares the estimated transfer rate with the two-slot baseline and returns
to two if the gain falls below 10%. Timeouts on different servers within a
minute can also lower the limit. Active uploads always finish their attempt.

Look for `Parallel` in **Recent activity** when the limit changes. A trial can
slow down a batch. Use `-c 2` to keep the previous fixed limit or `-c 1` to
upload one file at a time.

### Automatic recovery from HTTP 413

If a server rejects a file or chunk as too large, the uploader restarts that
file from the beginning with chunks up to half the rejected size, capped at
5 MiB and the configured chunk limit. Other uploads keep their original settings.

If the server rejects the smaller chunks too, the uploader requests another
server. It also requests another server if the rejection occurs on a short
final chunk or during finalization. Each restart counts toward `--retries`.
Files above the service's maximum size count as `Rejected`. The final summary
lists their names and sizes alongside the limit.

### Timeouts and resuming a batch

The uploader retries temporary failures during the service check, token
verification and album listing after 5, 10, 20 and 40 seconds. It reports
which step is waiting. This retry policy never repeats an album creation request.

If a direct upload or the final step of a chunked upload loses its response,
the uploader marks that file as pending and continues with the rest of the
queue. This also covers HTTP 408, server errors and missing or malformed
success responses when the server may have saved the file.

At the end of the batch, all pending files share one destination listing per
check. A single new ID with a matching filename and byte size confirms a file.
The uploader checks again after 1, 2 and 4 seconds if needed. A longer
`--delay` takes precedence. Temporary listing failures use separate waits of
5, 10, 20 and 40 seconds. Each page has a 30-second deadline, each listing
has 120 seconds and each round of confirmation checks has 180 seconds.

If a direct upload receives HTTP 502 or 503 before the final block of file data
starts, the uploader can retry within the attempt limit. HTTP 502 requests
another server and HTTP 503 retries on the current server. A connection
timeout can also trigger an immediate server switch.

If a connection fails before sending data, `--chunk-retries` limits retries
of that chunk. If the server may have received it, the next file attempt
starts from byte zero with a new upload ID to avoid duplicating bytes.
Each restart counts toward `--retries`.

If the server lookup times out, the queue pauses while one worker retries
after 5, 10, 20 and 40 seconds. A longer `--delay` takes precedence. These waits
are in addition to the time each request takes. The queue resumes automatically
when the lookup succeeds. If all four checks fail, the command exits with
status 1 and leaves pending files for the next run. Keep the album and run
the same command again to sync and resume.

### Automatic second round

Pending HTTP 502 and 503 responses get an extra destination check after 8
seconds. If files still appear to be missing, the uploader looks for a
different eligible server. It waits at least 8 more seconds before
the second round and refreshes the destination before each group of parallel
uploads. Files that have appeared in the meantime are confirmed without
another upload. If the listing temporarily omits earlier files, retries pause
until a fresh check confirms them.

Each uncertain write gets at most one more upload attempt within `--retries`.
With `--retries 1`, files already attempted are never resent. The uploader skips the retry if
the match is ambiguous, the listing is unavailable or incomplete, or no
alternative server is available. If the second response is lost, the uploader
checks the destination again and stops there.

The CLI reports unresolved files, verifies accepted uploads and exits with
status 1 if any files remain pending. A delayed listing can still lead to a
duplicate if the original upload appears only after the retry starts. Allow
the destination to settle before running the same command again.

### Server cooldowns

Three consecutive failures of the same kind on one server (HTTP 500, HTTP 502
or timeout) trigger a five-minute cooldown. Another full streak within five minutes
of expiry doubles the next cooldown to 10 minutes, then 20 minutes at most.
A successful new upload or five minutes without another full streak after
expiry resets the next cooldown to five minutes.

The first five minutes always block new uploads to that server. During the
extra time, one file can try it early if three lookups find no eligible
alternative. Success ends the cooldown. Failure leaves the original deadline
in place. An upload already in progress when the cooldown began cannot end
it early.

If three lookups find no eligible server, the uploader defers the file
and continues with the queue. Lookups do not count as upload
attempts. During the second round, the uploader requests a server again
and rechecks the destination before sending. A file that has never been
sent still gets its first attempt even with `--retries 1`.

The second round excludes the server that lost the reply. If no eligible
server is available, the uploader finishes the other groups and waits `--delay` once.
It then makes up to three final server lookups per affected file and checks
the destination again before sending. This does not increase `--retries` or
allow a second resend. If no eligible server is available, the file stays
pending and the command exits with status 1. Run the same command again
later to sync and resume.

The CLI remembers cooldowns across runs. On Windows it stores markers in
`%LOCALAPPDATA%\bunkr\cooldowns`. Other systems use
`$XDG_CACHE_HOME/bunkr/cooldowns` or `~/.cache/bunkr/cooldowns`. Markers use
a hash of the server origin and record the start time, duration and whether
the early attempt was used. If the cache is unavailable, cooldowns still
work in memory for the current run.

## One-way sync

Run the same command again to resume an interrupted batch or add files to an album.

Before sending any files, the uploader checks only the album selected with
`-n` or `-a`. Without either option, it checks only files without an album.
It never uses a local log to decide what to skip. If the listing fails twice, the
command exits with status 1 before sending any files. It also stops if an
unnamed destination entry has the same size as a pending file. Wait for the
listing to update or inspect the destination before resuming.

A remote match requires the same filename and size in bytes. Each remote entry
counts once, even when using `--recurse`. The uploader recognizes older URL-encoded
filenames. It does not download remote files to compare their contents, so a
change that preserves both the filename and the size can go undetected.

When local files share a size and at least one is pending, the uploader compares
their SHA-256 hashes. It uploads the first copy in scan order, even if the others
have different names or are in subfolders. If any copy already matches the
destination, the uploader skips the whole group. The `Local duplicates` count
appears only when it is nonzero and is included in `Skipped`.

If the destination matches only some files with the same name and size, the
uploader checks whether the local copies are identical. If they differ or
cannot be read, it stops before uploading. Check which file is missing and
give it a distinct name before resuming.

The sync summary shows how many files were skipped and how many will be sent.
If all files are present, the command succeeds without contacting an upload node.
Sync never downloads, deletes, moves or replaces remote files. Removing a local
file leaves the remote copy intact. An interrupted file starts over on the next run.

## Upload verification

After the batch, the CLI checks accepted files against the destination.
If Bunkr returns a link to an existing file, the uploader verifies that the
link identifies one file in the same destination with the exact byte size.
This also works when the local filename differs.
Files skipped during sync are excluded. A file confirmed by the listing gets
one JSONL record even if the listing has no link. The batch summary counts
unconfirmed uploads separately from failed uploads.
On a controlled interruption, it finishes writing queued JSONL records before exiting.

Verification matches each remote file once by ID or link and size, falling
back to filename and size when needed. Recovered files require the same ID.
If files are missing, sizes differ or the listing fails, the CLI checks again
after one second. It reports size mismatches separately with both byte counts.
Unresolved issues, including possible duplicates, result in exit status 1.
Verification never resends, deletes or moves files.

The uploader writes logs and `*.results.jsonl` files to `bunkr_uploader_logs`
in the current working directory. Folder uploads skip these files and
`uploaded_bunkr.log`. Keep debug logs private because they can contain your API token.

## Command reference

`bunkr upload [OPTIONS] PATH` accepts a file or directory. Run
`bunkr upload --help` for the full command help.

| Option | Description | Default |
| --- | --- | --- |
| `-t`, `--token` | Bunkr API token | `BUNKR_TOKEN` environment variable |
| `-n`, `--album` | Album name | No album |
| `-a`, `--album-id` | Existing album ID, mutually exclusive with `-n` | Unset |
| `--auto-album` | Use the input folder's name. Cannot be combined with `-n` or `-a`. | Off |
| `--public`, `--no-public` | Enable or disable the public link and public listing for new albums. | Enabled |
| `--recurse` | Include files in subfolders | Off |
| `-c`, `--concurrent-uploads` | Fixed number of parallel uploads (1–50) | Adaptive (1–3, starts at 2) |
| `--chunk-size` | Size of each chunk for large files | Server maximum |
| `-R`, `--retries` | Maximum attempts per file, including the first | 3 |
| `--chunk-retries` | Maximum attempts per chunk, including the first | 2 |
| `--delay` | Seconds to wait before retrying | 1 |

Use `--no-public` with a new album name to request that Bunkr disable both the
album's public link and its listing on bunkr-albums.io. Existing albums keep
their settings. Check both options in the dashboard before uploading sensitive
content. These settings do not guarantee that individual file links are private.

## TODO

### Next steps

- [ ] Compare `-c 1` with `-c 2` for large files and `-c 2` with `-c 3` for
  small files.
  Measure verified bytes per second, retries and timeouts under similar network
  conditions.
- [ ] Use those results to evaluate adaptive concurrency when the user omits
  `-c`.
- [ ] Avoid resending files that Bunkr accepted but the target album still does
  not list on the next run.

### Live testing

- [ ] Confirm that `--auto-album --recurse` puts files from all subfolders in
  one album.
- [ ] Verify that active cooldowns survive a restart and repeated failures
  extend them to 10 and then 20 minutes.
- [ ] Confirm that smaller chunks allow an upload to finish after HTTP 413.

### Under consideration

- [ ] Investigate why the API and dashboard sometimes disagree about which album
  contains a file.
- [ ] Identify files in other albums by ID and size without moving them.
- [ ] Add optional ZIP compression and clean up temporary archives.

### Completed

- [x] Separate the API client from the uploader and migrate to `aiohttp`.
- [x] Support recursive uploads, public and private albums, and selection by
  name, ID or folder name.
- [x] Skip files already in the destination and detect local duplicates by
  content.
- [x] Show live progress with Rich, verify uploads and save results in JSONL.
- [x] Apply progressive cooldowns after repeated HTTP 500, HTTP 502 or timeout errors.
- [x] Check pending uploads every 60 seconds while the queue is busy and check
  again before retrying.
- [x] Document installation, updates and upload options.
- [x] Run automated tests and Ruff checks in GitHub Actions.

## Acknowledgments

Bunkr Uploader builds on [NTFSvolume/bunkr](https://github.com/NTFSvolume/bunkr)
and the original [bunkrr-uploader](https://github.com/alexmi256/bunkrr-uploader)
by [Alex Mihailescu (@alexmi256)](https://github.com/alexmi256).

Thanks to [Rob (@rob-oppen)](https://github.com/rob-oppen). His
[Bunkr uploader](https://github.com/rob-oppen/bunkr-uploader) inspired the
remote album checks used for one-way sync and upload verification.

Maintained by [@tokkdopel](https://github.com/tokkdopel).

## License

[MIT](LICENSE)
