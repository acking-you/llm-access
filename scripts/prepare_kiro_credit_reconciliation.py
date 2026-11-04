#!/usr/bin/env python3
"""Prepare a credit-only bootstrap from a bounded, paginated usage export.

This generates SQL; it never connects to a database. Stop API/control-rollup
writers, drain their old journals, and export the final window before applying.
Never replay key/token rollups to recover historical account credits.
"""

import argparse
import json
from decimal import Decimal
from pathlib import Path


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def prepare(document):
    summary = document["summary"]
    account = summary["account"]
    start, end = int(summary["start_ms"]), int(summary["end_ms"])
    if not isinstance(account, str) or not account or start >= end:
        raise ValueError("invalid account/window")
    complete = document.get("coverage_complete") is True
    if complete and (document.get("unavailable_windows") or document.get("unavailable_events")):
        raise ValueError("unavailable history cannot be marked reconciled")
    credit_total, missing_events, attribution_missing = Decimal(0), 0, 0
    models = set()
    seen = set()
    for event in document["events"]:
        if event["id"] in seen:
            raise ValueError("duplicate event id")
        seen.add(event["id"])
        if event["account_name"] != account or not start <= event["created_at"] < end:
            raise ValueError("event outside account/window")
        models.add(event.get("mapped_model") or event.get("model") or "(unknown)")
        if "credit_accounts" not in event:
            raise ValueError("export must retain credit account attribution")
        owners = {(a["provider_type"], a["account_name"]) for a in event["credit_accounts"]}
        attributable = owners == {("kiro", account)}
        attribution_missing += int(not attributable)
        raw = event.get("credit_usage")
        if raw is None or event.get("credit_usage_missing") or not attributable:
            missing_events += 1
        else:
            credit = Decimal(str(raw))
            if not credit.is_finite() or credit < 0:
                raise ValueError("invalid credit charge")
            credit_total += credit
    if not models or len(seen) != summary["rows"]:
        raise ValueError("empty or inconsistent event count")

    name = literal(account)
    covered = "true" if complete else "false"
    delimiter = "$credit_reconcile$"
    while delimiter in account:
        delimiter = delimiter[:-1] + "_x$"
    # A concurrent/newer charge or a nonmatching existing bootstrap aborts the
    # transaction. Reapplying exactly this snapshot is an idempotent assignment.
    sql = f"""-- Generated credit-only reconciliation; account {account!r}.
-- Writers MUST be stopped and old journals drained before this bootstrap.
-- Coverage complete: {covered}; missing metering remains explicitly counted.
BEGIN;
SET LOCAL standard_conforming_strings = on;
SELECT account_name FROM llm_kiro_accounts WHERE account_name = {name} FOR UPDATE;
SELECT model FROM llm_account_model_usage_rollups
 WHERE provider_type = 'kiro' AND account_name = {name} FOR UPDATE;
DO {delimiter}
BEGIN
 IF NOT EXISTS (SELECT 1 FROM llm_kiro_accounts WHERE account_name = {name}) THEN
  RAISE EXCEPTION 'account does not exist';
 END IF;
 IF {covered} AND EXISTS (SELECT 1 FROM llm_kiro_accounts
     WHERE account_name = {name} AND created_at_ms < {start}) THEN
  RAISE EXCEPTION 'export starts after account creation; history is incomplete';
 END IF;
 IF EXISTS (SELECT 1 FROM llm_account_model_usage_rollups
     WHERE provider_type = 'kiro' AND account_name = {name} AND last_used_at_ms >= {end}) THEN
  RAISE EXCEPTION 'newer usage exists; stop writers and refresh the export';
 END IF;
 IF EXISTS (SELECT 1 FROM llm_account_model_usage_rollups r
     WHERE r.provider_type = 'kiro' AND r.account_name = {name}
       AND NOT ((r.credit_total = 0 AND r.credit_missing_events = 0)
         OR (r.model = '(unknown)' AND r.credit_total = {credit_total}
             AND r.credit_missing_events = {missing_events}
             AND r.credit_history_complete = {covered}))) THEN
  RAISE EXCEPTION 'credit counter already changed; bootstrap would overwrite charges';
 END IF;
 -- Old root records can include same-account auxiliary models. Preserve the
 -- known account total in the existing unknown-model bucket rather than
 -- inventing a historical split between actual model token rows.
 INSERT INTO llm_account_model_usage_rollups
     (provider_type, account_name, model, updated_at_ms)
 VALUES ('kiro', {name}, '(unknown)', {end})
 ON CONFLICT (provider_type, account_name, model) DO NOTHING;
 UPDATE llm_account_model_usage_rollups SET
     credit_total = {credit_total}, credit_missing_events = {missing_events}
 WHERE provider_type = 'kiro' AND account_name = {name} AND model = '(unknown)';
 UPDATE llm_account_model_usage_rollups SET
     credit_history_complete = {covered}
 WHERE provider_type = 'kiro' AND account_name = {name};
END
{delimiter};
COMMIT;
"""
    report = {
        "account": account, "start_ms": start, "end_ms": end,
        "events": len(seen), "coverage_complete": complete,
        "known_credits": str(credit_total), "missing_credit_events": missing_events,
        "credit_attribution_missing": attribution_missing,
        "source_models": len(models), "opening_balance_model": "(unknown)",
    }
    return sql, report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    sql, report = prepare(json.loads(args.input.read_text()))
    args.output.write_text(sql)
    args.output.chmod(0o600)
    print(json.dumps(report))


if __name__ == "__main__":
    main()
