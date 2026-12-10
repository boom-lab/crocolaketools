#!/usr/bin/env bash
#
# Deprecated: call crocolake_argo_gdac_paths instead. Kept so that jobs
# calling this file by path keep working; to be removed in a later release.
exec crocolake_argo_gdac_paths "$@"
