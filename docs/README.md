# Furnilytics Python client documentation

**Status:** current index
**Last reviewed:** 2026-12-04

The root `README.md` is the canonical user guide for installation,
authentication, dataset discovery, filtering and error handling.

## Repository boundary

This package is a consumer of `https://api.furnilytics.com`. It does not own
API datasets, API endpoint implementation or publication workflows.

## Maintainer checklist

Keep the package README, PyPI project metadata and examples synchronized with
the public API documentation and OpenAPI schema. Releases should run package
tests and build validation before the tagged publish workflow.

Add future release, compatibility and architecture notes under this directory.
