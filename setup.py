from setuptools import setup, find_packages

with open("README.md", 'r') as f:
    long_description = f.read()

setup(
    name='crocolaketools',
    version='1.2.0.dev0',
    description='Package to generate and load CrocoLake',
    license="GNU GPLv3",
    long_description=long_description,
    author='Enrico Milanese',
    author_email='enrico.milanese@whoi.edu',
    packages=find_packages(exclude=["tests", "tests.*"]),
    python_requires='>=3.11',
    # Lower bounds are the versions production runs (environment.yml)
    install_requires=[
        # argopy 1.4 decodes blank *_ADJUSTED_QC flags as 9 instead of 0,
        # which changes the raw Argo parquet; keep production's decoding
        'argopy>=1.3.1,<1.4',
        'bokeh>=3.4.2',
        'dask[dataframe]>=2024.7.1',
        'distributed>=2024.7.1',
        'erddapy>=2.2.1',
        'gsw>=3.6.19',
        'h5netcdf>=1.4',
        'h5py>=3.11',
        'netCDF4>=1.5.3',
        'numpy>=1.26.4',
        'pandas>=2.2.3',
        'pyarrow>=16.1.0',
        'python-dateutil>=2.8.2',
        'pyyaml>=6.0',
        'requests>=2.28',
        'scipy>=1.13.1',
        'tqdm>=4.66',
        'urllib3>=1.26',
        'xarray>=2025.7.0',
        'yq>=3.0',
    ],
    extras_require={
        'test': ['pytest>=8', 'pytest-socket>=0.7'],
    },
    entry_points={
        'console_scripts': [
            'argo2argoqc_bgc = scripts.argo2argoqc_bgc:main',
            'argo2argoqc_phy = scripts.argo2argoqc_phy:main',
            'argogdac2parquet = scripts.argogdac2parquet:argogdac2parquet',
            'crocolaketools = scripts.main:main',
            'download_crocolake = scripts.download_crocolake:main',
            'download_demo_data = scripts.download_demo_data:main',
            'download_glodap = scripts.download_glodap:main',
            'download_oleanderXBT = scripts.download_oleanderXBT:main',
            'download_saildrones = scripts.download_saildrones:main',
            'download_spraygliders = scripts.download_spraygliders:main',
            'download_ioos_gliders = scripts.download_ioos_gliders:main',
            'glodap2parquet = scripts.glodap2parquet:main',
            'merge_crocolake = scripts.merge_crocolake:main',
            'oleanderXBT2parquet = scripts.oleanderXBT2parquet:main',
            'saildrones2parquet = scripts.saildrones2parquet:main',
            'spray2parquet = scripts.spray2parquet:main',
            'spots2parquet = scripts.spots2parquet:main',
        ],
    },
    include_package_data=True,
    package_data={
        "crocolaketools": [
            "config/datasets.example.yaml",
            "config/dask_cluster.example.yaml",
            "config/generate_crocolake_symlinks.sh",
            "config/resolve_config_dir.sh",
            "utils/parse_yaml_argo_gdac.sh",
        ]
    }
)
