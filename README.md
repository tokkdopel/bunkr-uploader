# Bunkr Uploader

Upload files and folders to Bunkr from the command line. Run the same command
again to send only the files missing from your destination.

## Features

- Upload a single file, a folder, or a folder and all its subfolders.
- Create an album by name or add files to an existing one.
- Upload files in parallel and split large files into chunks automatically.
- Set separate attempt limits for files and chunks.
- Request another server after an HTTP 502 error and restart the affected file.
- Track each upload with a progress bar, server address, and final file link.
- Skip files already in the destination without relying on local logs.
- Verify new uploads against the destination and save per-file results in JSONL.

<div align="center">

![Server addresses and progress bars for active uploads](assets/preview1.png)

![Completed uploads and file links](assets/preview2.png)

</div>

## Installation

You need Python 3.11 or later, pip, and Git. Install this fork directly from GitHub.

```shell
python -m pip install "git+https://github.com/tokkdopel/bunkr.git@master"
bunkr upload --help
```

## Updating

Use the same Python environment you used for installation. This command
reinstalls the latest code from `master` and its dependencies, even when
the package version is unchanged.

```shell
python -m pip install --upgrade --force-reinstall "git+https://github.com/tokkdopel/bunkr.git@master"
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

**Include subfolders** in the same album with `--recurse`. This example runs
two uploads at a time and waits three seconds between failed attempts.

```bat
bunkr upload -n "Summer trip" --recurse -c 2 --retries 5 --chunk-retries 5 --delay 3 "D:\Photos\Summer trip"
```

## One-way sync

Run the same command again to resume an interrupted batch or add files to an album.

Before sending any files, the uploader reads the destination's file list. With
`-n` it checks only that album. Without `-n` it checks only files without an album.
It never uses a local log to decide what to skip. If the listing fails twice, the
command exits with status 1 before sending any files.

A remote match requires the same filename and size in bytes. Each remote entry
counts once, even when using `--recurse`. The uploader recognizes older URL-encoded
filenames. It does not download remote files to compare their contents, so a
change that preserves both the filename and the size can go undetected.

When local files share a size and at least one is pending, the uploader compares
their SHA-256 hashes. It uploads the first copy in scan order, even if the others
have different names or are in subfolders. If any copy already matches the
destination, the uploader skips the whole group. The `Local duplicates` count
appears only when it is nonzero and is included in `Skipped`.

The sync summary shows how many files were skipped and how many will be sent.
If all files are present, the command succeeds without contacting an upload node.
Sync never downloads, deletes, moves or replaces remote files. Removing a local
file leaves the remote copy intact. An interrupted file starts over on the next run.

## Upload verification

After the batch, the CLI checks the files accepted during this run. The per-file
log lines and JSONL records report the actual upload responses. The final summary
reports how many of those files were found in the destination. Files skipped
during sync have already been checked and are excluded from these counts.

The check uses the file link identifier and size. When an identifier is unavailable,
it compares the decoded filename and size. A remote file counts only once.
If files are missing or the listing fails, the CLI reads the destination again after
one second. It lists missing filenames or reports an incomplete check and exits
with status 1 if a problem remains. It never resends or moves files during verification.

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
| `--recurse` | Include files in subfolders | Off |
| `-c`, `--concurrent-uploads` | Number of parallel uploads (1–50) | 2 |
| `--chunk-size` | Size of each chunk for large files | Server maximum |
| `-R`, `--retries` | Maximum attempts per file, including the first | 3 |
| `--chunk-retries` | Maximum attempts per chunk, including the first | 2 |
| `--delay` | Seconds to wait before retrying | 1 |

The CLI accepts `--public` and `--no-public`, but currently
creates public albums regardless of that setting. Check the album's visibility
in your Bunkr dashboard before uploading.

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

## Acknowledgments

This project is a fork of [NTFSvolume/bunkr](https://github.com/NTFSvolume/bunkr),
based on the original work by [alexmi256](https://github.com/alexmi256/bunkrr-uploader).

Thanks to [Rob (@rob-oppen)](https://github.com/rob-oppen) for
[bunkr-uploader](https://github.com/rob-oppen/bunkr-uploader), which inspired
the remote album checks used for one-way sync and upload verification.

## License

[MIT](LICENSE)
