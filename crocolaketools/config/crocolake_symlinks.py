#!/usr/bin/env python3

## @file crocolake_symlinks.py
#
# Rebuild the directory of symlinks that CrocoLakeLoader reads CrocoLake from.
#
## @date Thu 10 Dec 2026

##########################################################################
import os
from pathlib import Path

import yaml

from crocolaketools.config import config_paths as cfgp

##########################################################################

#: Key that says whether a dataset is linked into CrocoLake. Required, so
#: whoever adds a dataset decides; e.g. ARGO-GDAC sets it to false, since its
#: raw parquet would duplicate the ARGO (QC) dataset made from it.
IN_CROCOLAKE = "in_crocolake"


def linked_datasets(db_type: str) -> dict[str, tuple[str, Path]]:
    """Return {dataset key: (link name, outdir_pq)} for one db_type.

    Every dataset with outdir_pq must set in_crocolake to true or false,
    except CROCOLAKE, the merged output, which is never linked. The link name
    is db_codename, falling back to the basename of outdir_pq.
    """
    config_file = cfgp.get_config_paths_file()
    links = {}
    for key, fields in yaml.safe_load(config_file.read_text()).items():
        if not isinstance(fields, dict) or "outdir_pq" not in fields:
            continue
        include = fields.get(IN_CROCOLAKE)
        is_crocolake = fields.get("db") == "CROCOLAKE"
        if include if is_crocolake else not isinstance(include, bool):
            problem = (
                "is true; CrocoLake cannot be linked into itself"
                if is_crocolake
                else f"must be true or false, got {include!r}"
            )
            raise ValueError(f"{key}.{IN_CROCOLAKE} {problem} (in {config_file}).")
        if include and fields.get("db_type") == db_type:
            outdir = cfgp.resolve_config_path(fields["outdir_pq"])
            links[key] = (fields.get("db_codename") or outdir.name, outdir)
    return links


def generate_crocolake_symlinks(db_type: str) -> Path:
    """Replace the symlinks in CROCOLAKE_<db_type>.ln_path; return ln_path.

    Datasets whose outdir_pq does not exist yet are skipped. Nothing is
    removed if the config lists no dataset to link.
    """
    ln_path = cfgp.get_config_paths_field("CROCOLAKE_" + db_type, "ln_path")
    links = linked_datasets(db_type)
    if not links:
        raise RuntimeError(
            f"No datasets with db_type {db_type} in {cfgp.get_config_paths_file()}. Refusing to remove the existing symlinks in {ln_path}, since there would be nothing to replace them with."
        )

    ln_path.mkdir(parents=True, exist_ok=True)
    for entry in os.scandir(ln_path):
        if entry.is_symlink():
            os.unlink(entry.path)

    for link_name, outdir in links.values():
        if not outdir.is_dir():
            print(f"{outdir} does not exist (not generated yet?), not linking it.")
            continue
        print(f"Creating symlink for {link_name} in {ln_path} (points to: {outdir})")
        # trailing slash kept from the shell script this replaced
        os.symlink(str(outdir) + os.sep, ln_path / link_name)
    return ln_path
