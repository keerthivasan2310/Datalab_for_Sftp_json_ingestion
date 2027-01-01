"""Generate a synthetic hhf landing batch into the sample UC Volume.

Python-file lane (``spark_python_task``): headless, side-effectful edge work
that writes FILES into a Volume — never into an SDP-owned table (single-writer
invariant). The output mirrors the SFTP landing layout, so pointing the
pipeline's landing variables at this volume makes ``hhf_etl`` ingest the batch
with no other change.

All logic lives in ``hhf_etl.synthetic`` (pure, unit-tested); this entry point
only resolves flags and reports the summary as JSON.

Flags are the kebab-case form of the job parameters declared in
``projects/hhf/resources/hhf_synthetic_data.job.yml``.
"""

from __future__ import annotations

import json
import sys

from datalab.params import cli_params
from hhf_etl.synthetic import generate

PARAMETER_NAMES = (
    "output_path",
    "customers",
    "products",
    "conversations",
    "messages_per_conversation",
    "seed",
    "invalid_ratio",
)


def main(argv: list[str] | None = None) -> int:
    values = cli_params(argv, PARAMETER_NAMES)
    summary = generate(
        output_root=values["output_path"],
        customers=int(values["customers"]),
        products=int(values["products"]),
        conversations=int(values["conversations"]),
        messages_per_conversation=int(values["messages_per_conversation"]),
        seed=int(values["seed"]),
        invalid_ratio=float(values["invalid_ratio"]),
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    # Call main(), never `raise SystemExit(main())`: the Databricks python-task
    # runner surfaces SystemExit (even code 0) as a task failure.
    main(sys.argv[1:])
