# Bunkr Uploader

[![PyPI - Version](https://img.shields.io/pypi/v/bunkr)](https://pypi.org/project/bunkr/)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/bunkr?style=flat)](https://pypi.org/project/bunkr/)
[![linting - Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/NTFSvolume/bunkr/actions/workflows/ruff.yml)
[![GitHub License](https://img.shields.io/github/license/NTFSvolume/bunkr)](https://github.com/NTFSvolume/bunkr/blob/master/LICENSE)

## Supports

- Bunkr accounts
- Parallel uploads
- Retries
- Progress bars
- One-way sync from the local folder to the selected album
- Automatic upload verification

<div align="center">

![Preview1](https://raw.githubusercontent.com/NTFSvolume/bunkrr-uploader/refs/heads/master/assets/preview1.png)

![Preview2](https://raw.githubusercontent.com/NTFSvolume/bunkrr-uploader/refs/heads/master/assets/preview2.png)

</div>

### One-way sync

Run the same command again to resume an interrupted batch or add files to an album.

```shell
bunkr upload -n "My album" -c 2 "path/to/folder"
```

Before sending any files, the uploader reads the destination's file list. With
`-n` it checks only that album. Without `-n` it checks only files without an album.
It never uses a local log to decide what to skip. If the listing fails twice, the
command exits with status 1 before sending any files.

A match requires the same filename and size in bytes. Each remote entry counts
once, even when using `--recurse`. The uploader recognizes older URL-encoded
filenames. It does not compare file contents, so a change that preserves both
the filename and the size can go undetected.

The sync summary shows how many files were skipped and how many will be sent.
If all files are present, the command succeeds without contacting an upload node.
Sync never downloads, deletes, moves or replaces remote files. Removing a local
file leaves the remote copy intact. An interrupted file starts over on the next run.

### Upload verification

After the batch, the CLI checks the files accepted during this run. The per-file
log lines and JSONL records report the actual upload responses. The final summary
reports how many of those files were found in the destination. Files skipped
during sync have already been checked and are excluded from these counts.

The check uses the file link identifier and size. When an identifier is unavailable,
it compares the decoded filename and size. A remote file counts only once.
If files are missing or the listing fails, the CLI reads the destination again after
one second. It lists missing filenames or reports an incomplete check and exits
with status 1 if a problem remains. It never resends or moves files during verification.

Directory uploads ignore `uploaded_bunkr.log` and the uploader's own logs in
`bunkr_uploader_logs`.

### Command reference

```shell
Usage: bunkr upload --token STR [OPTIONS] PATH

Upload a file or files to bunkr

╭─ Arguments ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ *  PATH  File or directory to look for files in to upload [required]                                                                               │
╰────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Parameters ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│    --recurse                Read files in PATH recursely [default: False]                                                                          │
│ *  --token -t               API token for your account so that you can upload to a specific account/folder. You can also set the BUNKR_TOKEN       │
│                             environment variable for this [env var: BUNKR_TOKEN] [required]                                                        │
│    --album -n               Name to use for album. If an album with this name already exists, add the files to that album                          │
│    --concurrent-uploads -c  Maximum parallel uploads to do at once [default: 2]                                                                    │
│    --chunk-size             Size of chunks to use for uploads. 0 or None will use the server's maximum chunk size                                  │
│    --public --no-public     Make all uploaded files public [default: True]                                                                         │
│    --retries -R             Maximum upload attempts per file, including the first [default: 3]                                                     │
│    --chunk-retries          How many times to retry a failed chunk upload [default: 2]                                                             │
│    --delay                  How many seconds to wait in between failed upload attempts [default: 1.0]  
```

## TODO

- [X] Slit API and UploadClient
- [X] Migrate to aiohttp
- [X] Upload logging
- [X] Replace tqdm with rich progress
- [X] Skipping files already present in the destination
- [X] Private and public directory uploads
- [ ] Update README
- [X] Make it work
- [ ] Add file zipping and cleanup
- [ ] Add tests
- [ ] Add github runners for tests
- [X] Recursive directory upload support

Original code by [alexmi256](https://github.com/alexmi256/bunkrr-uploader)
