#!/usr/bin/env python3
from crocolaketools.downloader.downloaderIOOSGliders import DownloaderIOOSGliders
from scripts import _cli


def download_ioos_gliders(
    config: dict = None,
    overwrite: bool = None,
    dryrun: bool = None,
    num_threads: int = None,
    sync: bool = None,
) -> tuple:
    """
    Run the IOOS Glider DAC incremental sync.
    """
    if config is None:
        config = {"db": "IOOS_GLIDERS", "db_type": "PHY"}

    # only override datasets.yaml values if explicitly passed via CLI/API;
    # None means "not set, let datasets.yaml decide"
    options = dict(overwrite=overwrite, dryrun=dryrun, sync=sync)
    options["num_threads"] = num_threads
    config.update({k: v for k, v in options.items() if v is not None})

    return DownloaderIOOSGliders(config=config).download()


def main():
    args = _cli.parse_args(
        "Incrementally sync IOOS Glider DAC delayed-mode datasets from "
        "gliders.ioos.us/erddap to the local path configured in datasets.yaml.",
        {
            "--sync": "Compare server timestamps against local files and re-download updated datasets. Overrides sync setting in datasets.yaml.",
            "--overwrite": "Re-download all files, even those already present and current.",
            "--dry-run": "Print a download summary without fetching any files.",
            "--threads": "Number of parallel download threads. If not set, uses the value from datasets.yaml (num_threads).",
        },
        {
            "--sync": _cli.FLAG,
            "--overwrite": _cli.FLAG,
            "--dry-run": {**_cli.FLAG, "dest": "dryrun"},
            "--threads": {"type": int, "metavar": "N"},
        },
    )

    # selects the IOOS_GLIDERS_PHY entry of datasets.yaml; IOOS gliders have PHY only
    config = {"db": "IOOS_GLIDERS", "db_type": "PHY"}

    # only pass flags that were explicitly set; don't override datasets.yaml
    # with argparse defaults
    download_ioos_gliders(
        config=config,
        overwrite=args.overwrite or None,
        dryrun=args.dryrun or None,
        sync=args.sync or None,
        num_threads=args.threads,
    )


if __name__ == "__main__":
    main()
