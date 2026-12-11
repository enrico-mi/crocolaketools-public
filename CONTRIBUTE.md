# Contributing to CrocoLakeTools

Thank you for considering contributing to CrocoLakeTools! Your contributions help us improve and grow this project. To ensure a smooth collaboration, please follow the guidelines outlined in this document.

## Table of Contents

1. [Introduction](#introduction)
2. [How to Contribute](#how-to-contribute)
3. [Submitting Issues](#submitting-issues)
4. [Submitting Pull Requests](#submitting-pull-requests)
5. [Coding Standards](#coding-standards)
7. [Developing Converters](#developing-converters)
8. [Testing](#testing)
9. [Code of Conduct](#code-of-conduct)
10. [Communication](#communication)
11. [Databases of Interest](#databases-of-interest)

## Introduction

CrocoLakeTools is a Python package designed to generate CrocoLake, a database of oceanographic observations developed and maintained under the NSF-sponsored project CROCODILE. We welcome contributions from the community to help enhance and expand the functionality of this package.

## How to Contribute

Note that in December 2026 we moved to [GitHub workflow](https://docs.github.com/en/get-started/using-github/github-flow) (from git workflow). In other words, please open PRs to merge into `main` (`develop` is retired)

To contribute to CrocoLakeTools, please follow these steps:

1. **Fork the Repository**: Fork the [CrocoLakeTools repository](https://github.com/boom-lab/crocolaketools.git) to your own GitHub account.
2. **Create a Branch**: Create a new branch for your feature. You'll generally want to branch off of `main`.
3. **Make Changes**: Make your changes in the new branch.
4. **Commit Changes**: Commit your changes with clear and descriptive commit messages.
5. **Push to Fork**: Push your changes to your forked repository.
6. **Open a Pull Request**: Open a pull request (PR) to merge your changes into the `main` branch of the original repository.

## Submitting Issues

If you encounter any issues or have feature requests, please submit them through the [GitHub Issues page](https://github.com/boom-lab/crocolaketools/issues). Provide as much detail as possible to help us understand and address the issue.

## Submitting Pull Requests

When submitting a pull request, please ensure the following:

- Your PR is submitted from a forked repository.
- Your PR targets the `main` branch.
- Your PR has been assigned for review to a member of the CrocoLake team (currently @enrico-mi).

## Coding Standards

Please adhere to the following coding standards:

- Format Python code with [black](https://black.readthedocs.io/). Install the pinned version with `pip install -e '.[dev]'` and run `black .` before committing. CI runs `black --check` and fails if any file would be reformatted.
- Write clear and concise commit messages.
- Comment your code where necessary to explain complex logic.

## Developing Converters

When developing new converter modules, please follow these guidelines:

- **Module Placement**: Each new converter should be placed in the `converter` modules folder.
- **Usage Scripts**: Each new converter should be accompanied by a script in the `scripts` folder demonstrating how to use it.
- **Starting Point**: To develop a new converter module, refer to the existing converters in the `converter` folder as a starting point (`converterSPOTS` for a single .csv file, `converterOleanderXBT` for netCDF files, `converterSprayGliders` for netCDF files that are split before converting).
- **Shared Utilities**: Shared utilities like dictionaries used to map and rename variables should be added to `crocolaketools/db_names.py` and `crocolaketools/db_params.py`.
- **Discussion**: Before developing a new converter, it is recommended to discuss its necessity and implementation with a member of the CrocoLake team.

### Adding a dataset

A new dataset `<DB>` touches these files:

1. `crocolaketools/db_names.py`: add `<DB>` to `databases` and its folder name to `databases_codenames`.
2. `crocolaketools/db_params.py`: add, by copying the SPOTS tables:
   - `params["<DB>"]`, the source variables to read;
   - `params["<DB>2CROCOLAKE"]`, the map from source names to CrocoLake names (those in `params["CROCOLAKE_PHY_QC"]` and `params["CROCOLAKE_BGC_QC"]`); variables the converter creates, such as `profile_nb` or `date_update`, are renamed here too;
   - `params["CROCOLAKE2<DB>"]`, the inverse map.
3. `crocolaketools/converter/converter<DB>.py`: the converter (see below).
4. `scripts/<db>2parquet.py`: the conversion script, registered under `[project.scripts]` in `pyproject.toml`. Copy `scripts/spots2parquet.py` (one csv file, PHY and BGC) or `scripts/oleanderXBT2parquet.py` (netCDF files, one database type); the command line and the converter configuration come from `scripts/_cli.py`.
5. `<DB>_PHY` and/or `<DB>_BGC` entries in `crocolaketools/config/datasets.example.yaml` and `tests/config/datasets.yaml`, and a cluster profile in `crocolaketools/config/dask_cluster.example.yaml` and `tests/config/dask_cluster.yaml`.
6. Tests in `tests/test_converter.py` and `tests/test_data.py`, a small fixture under `tests/fixtures/`, and a golden test (`pytest tests/test_golden.py --update-golden`).

New units go in `crocolaketools/db_units.py` and new unit conversions in `crocolaketools/converter/units_conversion.py`.

### Writing the converter

A converter subclasses the base class for its file format, which subclasses `Converter` (in `crocolaketools/converter/converter.py`):

- **one csv file**: subclass `ConverterCSV` (`converterCSV.py`, e.g. `converterSPOTS`). Set `DEFAULT_FILE`, the file read when no name is given, and optionally `CSV_KWARGS`, extra arguments to `dask.dataframe.read_csv` such as dtypes. Override `prepare_csv(self, ddf)` for changes needed before standardizing, such as renaming legacy columns (`converterGLODAP`).
- **netCDF files**: subclass `ConverterNetCDF` (`converterNetCDF.py`, e.g. `converterOleanderXBT`). Set `ENGINE` (default `"netcdf4"`) and optionally `OPEN_KWARGS` for `xarray.open_dataset`, and implement:
  - `dataset_to_df(self, ds)`, returning `(df, invars)`, the pandas dataframe of the variables of interest of the open dataset `ds` and the list of those variables;
  - `process_df(self, df, invars)`, returning the standardized pandas dataframe; the base class runs it in a dask task.

  Each file is read and processed in its own dask task and the results are gathered in one dask dataframe. Files are opened with `open_nc`, which holds the lock while the file is open and closes it; if the lock is not acquired within `LOCK_TIMEOUT` seconds it raises `TimeoutError` rather than skipping the file.

  Files too large to convert at once can be split along one dimension: set `SPLIT_DIM` and the size of each piece (`SPLIT_SIZE_KEY` in `datasets.yaml`, default `split_size`, and `DEFAULT_SPLIT_SIZE`), then convert with `split_and_convert()`, which writes the pieces to `tmp_path`, converts them and removes `tmp_path` (`converterSprayGliders`, and `converterSaildrones` when `split_size` is set). Values that describe a whole file, such as its first timestamp, must be computed in `file_attrs(self, ds)`, which stores them in each piece's global attributes; `dataset_to_df` then reads them from `ds.attrs` (see `converterSaildrones`).

Each converter provides:

- `DB = "<DB>"`, the name in `db_names.databases`. The inherited constructor then accepts either a config dictionary or only `db_type="phy"`/`"bgc"`, and reads the rest from `datasets.yaml`.
- `standardize_data(self, data)`: the source-specific steps (dates into `JULD`, QC flags, error columns, profile numbers, fill values), then `return super().standardize_data(data)`. The base method renames columns with `params["<DB>2CROCOLAKE"]`, drops the variables outside the PHY or BGC schema, adds the missing `_QC` and `_ERROR` columns, sets `DB_NAME`, wraps `LONGITUDE` to [-180, 180) and casts to the schema.
- Optionally, `self.cols_to_convert = {column: key}` in `__init__` (after calling `super().__init__`), to convert units with a function of `units_conversion.conversion_map` (see `converterSaildrones`).

The base class provides helpers for common steps:

| Helper | Use |
|---|---|
| `add_profile_number` | number the profiles of each platform from 1 when the source has no cycle number (`converterSPOTS`, `converterGLODAP`) |
| `mask_bad_values` | set to NA the values, and their flags, whose QC flag is not good (`converterSPOTS`, `converterGLODAP`) |
| `merge_sources` | merge source columns mapped to the same CrocoLake variable, e.g. two sensors, keeping the first value that is not NA (`converterSaildrones`) |
| `pressure_from_depth` | compute `PRES` from depth with GSW |
| `standardize_from_depth` | `pressure_from_depth`, standardize, and set QC flags to 1 (`converterOleanderXBT`) |
| `add_qc_flags` | set QC flags for variables that have none in the source |
| `remove_all_NAs`, `remove_empty_rows` | drop rows without measurements |

`convert()` then runs the whole pipeline: it reads the files, adds the derived variables if `add_derived_vars`, converts units, reorders the columns, drops duplicate rows, sorts by `PLATFORM_NUMBER`, `CYCLE_NUMBER` and `PRES`, and writes parquet. Override `convert()` only if the dataset needs extra steps.

A more detailed guide, with checks for profile numbering, QC semantics and validation, is in `.github/agents/converter-builder.agent.md`.

## Testing

CrocoLakeTools deals with converting files from one format to Parquet. Each new format should be testable on a small sample file. Ensure that your code includes tests for any new functionality or bug fixes. See the `tests` folder for examples of testing modules.

Set up the environment as described in the README's [Installation](README.md#installation) section, then run `pytest tests/test_golden.py`. Tests use the small fixtures committed under `tests/fixtures/`, so no data download is needed. If a change alters converter logic, and thus converter output, `tests/test_golden.py` will fail: regenerate with `pytest tests/test_golden.py --update-golden` and explain the resulting JSON diff in your pull request.

## Communication

For any questions or discussions, please use the [GitHub Discussions page](https://github.com/boom-lab/crocolaketools/discussions) or the issue tracker.
