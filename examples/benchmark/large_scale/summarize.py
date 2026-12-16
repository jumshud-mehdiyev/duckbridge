"""Aggregate successful end-to-end ETL timings without discarding failures."""

import argparse
import json
from collections import defaultdict
from statistics import median


def summarize(records):
    samples = defaultdict(list)
    failures = []
    for record in records:
        if record["kind"] == "etl" and not record["failed"]:
            samples[record["case"]].append(record["seconds"])
        elif record["kind"] == "failure" or (record["kind"] == "etl" and record["failed"]):
            failures.append(record)
    return {
        "etl": {
            case: {
                "n": len(values),
                "median_s": median(values),
                "min_s": min(values),
                "max_s": max(values),
            }
            for case, values in sorted(samples.items())
        },
        "failures": failures,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=argparse.FileType("r"))
    args = parser.parse_args()
    with args.results as stream:
        print(json.dumps(summarize(map(json.loads, stream)), indent=2))
