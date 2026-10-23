#!/usr/bin/env python3
"""Fit editable credit/input floors from exported successful native Kiro attempts.

Reads the usage-audit export (root records with optional ordered `attempts`).
Never connects to a service or changes runtime configuration. Raw exports and
reports belong outside the repository. Only the resulting reference coefficients
are suitable for reviewing as defaults.
"""

import argparse
import collections
import json
import math
from pathlib import Path
import re
import statistics


def model_id(model):
    model = re.sub(r"(?:-thinking)?-(?:low|medium|high|xhigh|max)$", "", model.strip().lower())
    model = model.removesuffix("-thinking").replace(".", "-")
    return "claude-opus-4-6" if model == "claude-4-6-opus" else model


def samples(records, key_name):
    accepted, dropped = [], collections.Counter()
    for row in records:
        if key_name and row.get("key_name") != key_name:
            dropped["other_key"] += 1
            continue
        attempt = (row.get("attempts") or [row])[-1]
        if row["status_code"] != 200 or attempt.get("status_code") != 200:
            dropped["failed"] += 1
            continue
        if attempt.get("provider_type", "kiro") != "kiro":
            dropped["other_provider"] += 1
            continue
        credit = attempt.get("credit_usage")
        if credit is None or attempt.get("credit_usage_missing"):
            dropped["missing_credit"] += 1
            continue
        credit = float(credit)
        uncached = attempt.get("input_uncached_tokens") or 0
        cached = attempt.get("input_cached_tokens") or 0
        if not math.isfinite(credit) or credit <= 0 or uncached + cached <= 0:
            dropped["nonpositive"] += 1
            continue
        accepted.append({
            "model": model_id(attempt.get("mapped_model") or attempt["model"]),
            "credits": credit, "input_tokens": uncached + cached,
            "cached": cached, "output": attempt.get("output_tokens") or 0,
        })
    return accepted, dict(dropped)


def fit(rows, min_samples):
    # Fixed credit bands; merge sparse neighbors before taking medians. Fit a
    # nondecreasing curve by weighted pool-adjacent-violators, not a cumulative
    # maximum that would propagate one high outlier into every later band.
    edges = [0, .1, .25, .5, 1, 2, 4, 8, math.inf]
    buckets, pending = [], []
    for low, high in zip(edges, edges[1:]):
        pending.extend(row for row in rows if low <= row["credits"] < high)
        if len(pending) >= min_samples:
            buckets.append(pending)
            pending = []
    if pending and buckets:
        buckets[-1].extend(pending)
    if not buckets:
        return None, []
    knots = [{"credits": statistics.median(r["credits"] for r in bucket),
              "input_tokens": statistics.median(r["input_tokens"] for r in bucket),
              "samples": len(bucket)} for bucket in buckets]
    blocks = []
    for i, knot in enumerate(knots):
        blocks.append([i, i, knot["samples"], knot["input_tokens"] * knot["samples"]])
        while len(blocks) > 1 and blocks[-2][3] / blocks[-2][2] > blocks[-1][3] / blocks[-1][2]:
            right = blocks.pop()
            left = blocks.pop()
            blocks.append([left[0], right[1], left[2] + right[2], left[3] + right[3]])
    for start, end, count, total in blocks:
        for i in range(start, end + 1):
            knots[i]["fitted_input_tokens"] = math.floor(total / count + .5)
    points = [{"credits": 0.0, "input_tokens": 0}]
    points.extend({"credits": round(k["credits"], 6), "input_tokens": k["fitted_input_tokens"]} for k in knots)
    return points, knots


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("--key-name")
    parser.add_argument("--reference", required=True)
    parser.add_argument("--min-samples", type=int, default=30)
    parser.add_argument("--max-input-growth-multiplier", type=float, default=3.0)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    if args.min_samples < 2:
        parser.error("--min-samples must be >= 2")
    if not math.isfinite(args.max_input_growth_multiplier) or not 1 <= args.max_input_growth_multiplier <= 10:
        parser.error("--max-input-growth-multiplier must be finite and between 1 and 10")
    accepted, dropped = samples(json.loads(args.export.read_text()), args.key_name)
    models, report = [], {}
    for model in sorted({row["model"] for row in accepted}):
        rows = [row for row in accepted if row["model"] == model]
        points, knots = fit(rows, args.min_samples)
        report[model] = {"samples": len(rows), "knots": knots}
        if points:
            models.append({"model": model, "points": points})
    args.output.write_text(json.dumps({"enabled": True, "reference": args.reference,
                                      "max_input_growth_multiplier": args.max_input_growth_multiplier,
                                      "small_request_burst": {"enabled": True, "max_input_tokens": 3000, "request_threshold": 5},
                                      "model_curves": models}, indent=2) + "\n")
    args.report.write_text(json.dumps({"accepted": len(accepted), "dropped": dropped, "models": report}, indent=2) + "\n")
    print(json.dumps({"accepted": len(accepted), "dropped": dropped, "models": len(models)}))


if __name__ == "__main__":
    main()
