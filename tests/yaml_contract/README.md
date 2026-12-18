# Shared Dobiss YAML configuration contract

This corpus is mirrored byte-for-byte in the two repositories:
- `dobiss-can2mqtt/tests/yaml_contract/cases.tsv`
- `esp32-can2matter/crates/dobiss-core/tests/yaml_contract/cases.tsv`

Both suites invoke the real application `load_config`, checking acceptance,
ordered name/address pairs, canonical uppercase addresses and in-memory
routing. They intentionally do not open CAN, MQTT, network, or hardware
connections. Existing CI test discovery runs them automatically.

## Corpus format

UTF-8, tab separated, one record per line: stable ID, Python expectation,
Rust expectation, reason, literal YAML with newline encoded as `\n`.
An expectation is `ERR` (reject), or `OK:` followed by semicolon-separated
`name@ADDRESS` pairs (empty suffix means an empty light list). Delimiters
are reserved in the fixture names; spaces and Unicode are preserved.
The TSV is not parsed as YAML, so fixture expectations cannot change with the
dependency under test. Negative tests require rejection, not exact upstream
error wording.

Portable cases use identical expectations. The Rust decimal inference and
YAML 1.1 single-letter boolean behavior deliberately differ from PyYAML's
resolver. Repeated merge keys, shadowed ill-typed duplicate fields and
non-string metadata keys are non-portable; the separate expectations guard
current behavior rather than recommending these constructs. Repeatable
ordinary keys and merge-sequence precedence are different concepts.
Quote ambiguous names/addresses to obtain portable configurations.

When adding a case, update both identical TSV copies in the same change
cycle. Check parity using two local checkouts (no network access needed):

```sh
cmp dobiss-can2mqtt/tests/yaml_contract/cases.tsv \
    esp32-can2matter/crates/dobiss-core/tests/yaml_contract/cases.tsv
```

## Offline validation

In the Python repo, use the existing hash-pinned environment. If installing
from a pre-populated, trusted wheelhouse, retain `--require-hashes` and
`--no-index`:

```sh
python -m pip install --no-index --find-links "$WHEELHOUSE" --require-hashes -r requirements-dev.txt
python scripts/check_pinned_dependencies.py
python -m unittest tests.test_yaml_contract -v
```

In the Rust repo, with the locked crates and Rust toolchain cached:

```sh
python3 scripts/check_yaml_locks.py
python3 scripts/test_yaml_locks.py
cargo fmt --all -- --check
cargo test --locked --offline -p dobiss-core --test yaml_contract
cargo clippy --locked --offline -p dobiss-core --all-targets -- -D warnings
```

For differential comparison, apply the respective test-only patch both to
the PR parent/base checkout and PR head checkout, in separate offline
environments with their own committed lockfiles. Do not edit dependencies
to install the comparison versions. The target contract intentionally
fails on PyYAML 6.0.4 for merge-sequence precedence (including a preferred
address collision) and the Python-only 6.0.5 base60 bound. These failures
are regression evidence, not tests to waive. Rust targets the existing
application options rather than the parser's defaults; no streaming reader
recovery is permitted by its single-document loader.

The Python-only test verifies the 1000/1001-place boundary in ignored
metadata, which still passes through `safe_load`. It is not a Rust numeric
schema requirement.
