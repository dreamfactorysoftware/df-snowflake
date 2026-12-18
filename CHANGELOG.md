# Change Log
All notable changes to this project will be documented in this file.
This project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]
### Changed
- With `DF_SCRIPTING_DISABLE=all`, connection values with `;`, private key files outside the storage folder, and keys given as a file path (`key.tmp_name`) other than an upload are refused (503).

## [1.5.5] - 2026-11-18
- Table filters with unparenthesized AND/OR (for example `a='x' OR b='y'`) parse correctly.

## 1.0.0

df-snowflake created
