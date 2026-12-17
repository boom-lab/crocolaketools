## CrocoLakeTools

CrocoLakeTools is the Python package used to generate CrocoLake -- a collection of oceanographic observations. It is part of CROCODILE (CESM Regional Ocean and Carbon cOnfigurator with Data assimilation and Embedding) and is supported by the National Science Foundation under Grant No. 2311383, “Collaborative Research: Frameworks: A community platform for accelerating observationally-constrained regional oceanographic modeling”.

CrocoLakeTools is composed of three main submodules, `downloader`, `converter` and `loader`, which retrieve the most recent version of some ocean observations datasets, convert them to CrocoLake's format, and load CrocoLake's data into a common dask dataframe.

### Table of Contents
1. [Quick start](#quick-start)
2. [Installation](#installation)
3. [Configuration](#configuration)
4. [Converting datasets and building CrocoLake](#converting-datasets-and-building-crocolake)
5. [Downloading CrocoLake](#downloading-crocolake)
6. [Notes and limitations](#notes-and-limitations)
7. [Available sources](#available-sources)
8. [Documentation](#documentation)
9. [Contact](#contact)

### Quick start

Install and check that the test suite passes:
```
git clone git@github.com:boom-lab/crocolaketools.git
cd crocolaketools
conda env create -f environment.yml
conda activate crocolaketools
pytest tests/
```

To convert a dataset, call its converter script pointing it to the folder with the configuration files. For example, try this with the small GLODAP sample that comes with the repository:

```
export CROCOLAKE_CONFIG_DIR=$PWD/tests/config
glodap2parquet
```

The parquet output is written to `tests/fixtures/parquet/demo_GLODAP_PHY/` and `demo_GLODAP_BGC/`. `tests/config` is a ready-made configuration that points at the samples in `tests/fixtures/`. Every converter in [Converting datasets](#converting-datasets-and-building-crocolake) runs against it the same way. Instead of exporting the variable, you can pass the directory to each command with `--config-dir tests/config` (see [Configuration](#configuration)).

To use CrocoLake without building it, go to [Downloading CrocoLake](#downloading-crocolake).

### Installation
```
git clone git@github.com:boom-lab/crocolaketools.git
cd crocolaketools
```

At this time we recommend using [conda](#conda). See here for [pip](#pip).

#### Conda

Install with
``` sh
conda env create -f environment.yml
```
and activate with `conda activate crocolaketools`.

#### pip

Install with:
```
pip install .
```

If you used an older version of crocolaketools (pre v1.2.0), you probably installed CrocoLakeLoader as a separate package: uninstall it first with `pip uninstall crocolakeloader`, as it is now part of this package.

### Configuration

The converters and downloaders read their settings from a configuration directory that holds two files:

- `datasets.yaml`: one entry per dataset and type (e.g. `GLODAP_PHY`). The main fields are `input_path` (where the original files are) and `outdir_pq` (where the parquet output goes). All fields are described at the top of the template.
- `dask_cluster.yaml`: the dask settings (workers, threads per worker, memory per worker) for each dataset.

There is no default configuration. To write your own, copy the templates into a new directory:
```
mkdir -p ~/my-crocolake-config
cp crocolaketools/config/datasets.example.yaml ~/my-crocolake-config/datasets.yaml
cp crocolaketools/config/dask_cluster.example.yaml ~/my-crocolake-config/dask_cluster.yaml
```
Then, in `datasets.yaml`, replace the `/path/to/...` placeholders of the datasets you will convert. Entries you do not use can stay as they are. In `dask_cluster.yaml`, reduce the workers and memory to fit your machine. Relative paths resolve against the configuration directory.

Set the directory once for the shell with `CROCOLAKE_CONFIG_DIR`, or pass it to a single command with `--config-dir`:
```
export CROCOLAKE_CONFIG_DIR=~/my-crocolake-config
glodap2parquet
# or
glodap2parquet --config-dir ~/my-crocolake-config
```
The scripts read their paths from `datasets.yaml`. To give them on the command line instead, pass the input path with `-i` and the output paths with the script's output options (see `<script> --help`); `dask_cluster.yaml` is still read from the configuration directory. `--config`, which versions before v1.2.0 needed to read `datasets.yaml`, is still accepted and has no effect.

### Converting datasets and building CrocoLake

Every converter runs as `<converter_script>`, with the configuration directory given as described in [Configuration](#configuration). The scripts currently supported are:

- GLODAP: `glodap2parquet`
- Spray Gliders: `spray2parquet`
- SPOTS: `spots2parquet`
- Oleander XBT: `oleanderXBT2parquet`
- Argo: `argo2argoqc_phy` and `argo2argoqc_bgc`

For legacy reasons, Argo is treated slightly differently, see [Argo](#argo).

#### Argo

##### Argo GDAC

To convert a local copy of the Argo GDAC, run:
```
argogdac2parquet --download false
```
It reads `input_path` and `outdir_pq` from the `ARGO-GDAC_PHY` and `ARGO-GDAC_BGC` entries of `datasets.yaml`. `input_path` is the folder holding the profiles (`<mirror>/GDAC/dac/`), and the index files are expected two levels above it, in `<mirror>/`. Without `--download false`, the converter first updates the local copy from the GDAC. Add `--db phy` or `--db bgc` to process one variant only. `argo_dl.sh` shows how to download data into the same directory structure.

##### Argo QC

This dataset requires a parquet copy of the original Argo data from the GDAC, in other words it requires Argo data in parquet as generated by `argogdac2parquet`. The test data already contains a converted copy of a small sample. To execute the converter, run:
```
argo2argoqc_phy
```
or
```
argo2argoqc_bgc
```
for the physical and biogeochemical dataset, respectively.

#### Delayed-mode compatibility

Standardized PHY and BGC rows include a binary `DMQC` column. A value of
`1` means that at least one QC-tracked measurement is present and every
present, QC-tracked measurement has mode `D` and flag 1 or 2. Per-variable
modes take precedence over the profile mode. Missing measurements are ignored.
Missing or out-of-range coordinates and negative practical salinity veto
compatibility. A value of `0` also covers sources without delayed-mode
evidence, so it does not by itself indicate a bad observation.

These checks leave original measurements and individual QC flags intact.
Raw GDAC intermediate files keep their existing schemas.

#### Building CrocoLake

Once you have two or more dataset in the parquet version, run:
```
merge_crocolake -d <var>
```
where you replace `<var>` with `PHY` for the physical version, and with `BGC` for the biogeochemical version. The `datasets.yaml` identifies all the paths where the script will look for the parquet datasets. The script merges them into a unified dataset.

### Downloading CrocoLake

You can download the most recent version of CrocoLake with:
```
download_crocolake -d CrocoLake -t PHY
```
Use `-t BGC` for the biogeochemical version, `--destination` to choose where to save it (default `./CrocoLake`). Run `download_crocolake --help` for all the options.

The same script also allows you to download only Argo data (in Parquet format) with `-d Argo`.

For examples of simple analyses from CrocoLake, see:

- [crocolake-python](https://github.com/boom-lab/crocolake-python/tree/main)
- [crocolake-matlab](https://github.com/boom-lab/crocolake-matlab/tree/main)
- [crocolake-julia](https://github.com/boom-lab/crocolake-julia/tree/main)

### Notes and limitations

CrocoLakeTools is continuously updated. We recommend to deploy it from `main` or the most recent release. 

#### `Converter`

The `Converter` class contains several sub-classes to convert from one source to the parquet format with CrocoLake structure. All classes inherit from the `Converter()` class and follow the same workflow, but each step can be highly specialized depending on the observations source.

#### `Downloader`

The `Downloader` class downloads the observations sources to convert. Its support varies across datasets, as we prioritize `Converter`s (in particular for single-file datasets like GLODAP or SPOTS).

#### `Loader`

The `Loader` class goal is to load each converted dataset. It is used to then merge them into CrocoLake, but if you want to explore each dataset separately you can use its tools.

### Available sources

CrocoLake includes [Argo](https://argo.ucsd.edu/), [GLODAP](https://glodap.info/), [Spray Gliders](https://spraydata.ucsd.edu/about/spray-glider), XBT data from the [Oleander project](https://www.aoml.noaa.gov/phod/goos/oleander/intro.php), [SPOTS time series](https://essd.copernicus.org/articles/16/1901/2024/). Tools for [TPOS Saildrones](https://www.pmel.noaa.gov/ocs/tpos-usv/) data are experimental.

We are always looking to include new sources. If you are interested in a particular dataset to be added, [get in touch](mailto:enrico.milanese@whoi.edu)!

### Documentation

CrocoLake's documentation is [here](https://crocolakedocs.readthedocs.io/en/latest/index.html).

### Contact

Enrico Milanese, enrico.milanese@whoi.edu
