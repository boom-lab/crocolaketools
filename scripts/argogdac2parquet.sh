#!/usr/bin/env bash

# Convert the Argo GDAC mirror to parquet, with the paths in datasets.yaml.
# The index files are expected two levels above input_path (the dac/ folder).

# Quit on error
set -e
set -o pipefail

# Lines of "VARIANT|input_path|outdir_pq", absolute and normalised
paths=$(crocolake_argo_gdac_paths PHY BGC)

while IFS='|' read -r var IN_PATH OUT_PATH; do

    if [ ! -d "$IN_PATH" ]; then
        echo "Error: Input path $IN_PATH does not exist."
        exit 1
    fi

    echo "Creating output $OUT_PATH directory if it does not exist"
    mkdir -p "$OUT_PATH"

    echo "Processing $var"
    echo "Input path: $IN_PATH"
    echo "Output path: $OUT_PATH"

    ## executing code
    argogdac2parquet \
        --db "$var" \
        --db_parquet "$OUT_PATH" \
        --gdac_index "$(dirname "$(dirname "$IN_PATH")")" \
        --db_nc "$IN_PATH" \
        --download "false" < /dev/null

done <<< "$paths"
