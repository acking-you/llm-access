import os
import subprocess
import unittest
import uuid
from urllib.parse import parse_qs, unquote, urlsplit

from prepare_kiro_credit_reconciliation import prepare


def export():
    document = {
        "summary": {"account": "account", "start_ms": 0, "end_ms": 30,
                    "rows": 3, "known_credits": "99999"},
        "coverage_complete": True,
        "events": [
            {"id": "a", "account_name": "account", "created_at": 10,
             "model": "opus", "credit_usage": "0.1", "credit_usage_missing": False},
            {"id": "b", "account_name": "account", "created_at": 15,
             "model": "opus", "credit_usage": "0.2", "credit_usage_missing": False},
            {"id": "c", "account_name": "account", "created_at": 20,
             "model": "opus", "credit_usage": None, "credit_usage_missing": True},
        ],
    }
    for event in document["events"]:
        event["credit_accounts"] = [{"provider_type": "kiro", "account_name": "account"}]
    return document


class ReconciliationTests(unittest.TestCase):
    def test_recounts_rows_with_decimal_arithmetic_and_keeps_missing_charges(self):
        _, report = prepare(export())
        self.assertEqual(report["known_credits"], "0.3")
        self.assertEqual(report["missing_credit_events"], 1)

    def test_rejects_duplicate_cross_account_out_of_window_and_invalid_charges(self):
        for field, value in [("id", "b"), ("account_name", "other"),
                             ("created_at", 30), ("credit_usage", "NaN"),
                             ("credit_usage", "-1")]:
            document = export()
            document["events"][0][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                prepare(document)

    def test_partial_coverage_stays_explicit_and_sql_names_are_quoted(self):
        document = export()
        document["coverage_complete"] = False
        document["summary"]["account"] = "a'$credit_reconcile$"
        for event in document["events"]:
            event["account_name"] = document["summary"]["account"]
            event["credit_accounts"][0]["account_name"] = document["summary"]["account"]
        sql, report = prepare(document)
        self.assertFalse(report["coverage_complete"])
        self.assertIn("DO $credit_reconcile_x$", sql)
        self.assertIn("a''$credit_reconcile$", sql)
        document["coverage_complete"] = True
        document["unavailable_windows"] = [{"start_ms": 0, "end_ms": 1}]
        with self.assertRaises(ValueError):
            prepare(document)
        del document["unavailable_windows"]
        document["unavailable_events"] = [{"id": "missing"}]
        with self.assertRaises(ValueError):
            prepare(document)

    def test_mixed_account_charges_are_not_copied_to_the_target_account(self):
        document = export()
        document["events"][1]["credit_accounts"].append(
            {"provider_type": "kiro", "account_name": "other"}
        )
        _, report = prepare(document)
        self.assertEqual(report["known_credits"], "0.1")
        self.assertEqual(report["missing_credit_events"], 2)
        self.assertEqual(report["credit_attribution_missing"], 1)
        del document["events"][0]["credit_accounts"]
        with self.assertRaisesRegex(ValueError, "retain credit account attribution"):
            prepare(document)

    @unittest.skipUnless(os.environ.get("TEST_POSTGRES_URL"), "isolated Postgres required")
    def test_postgres_bootstrap_is_idempotent_and_refuses_newer_or_changed_charges(self):
        schema = "credit_reconcile_" + uuid.uuid4().hex
        connection = urlsplit(os.environ["TEST_POSTGRES_URL"])
        env = {**os.environ, "PGHOST": connection.hostname or "127.0.0.1",
               "PGPORT": str(connection.port or 5432),
               "PGUSER": unquote(connection.username or ""),
               "PGPASSWORD": unquote(connection.password or ""),
               "PGDATABASE": unquote(connection.path.lstrip("/"))}
        sslmode = parse_qs(connection.query).get("sslmode")
        if sslmode:
            env["PGSSLMODE"] = sslmode[0]

        def psql(sql, check=True):
            return subprocess.run(["psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
                                  input=sql, text=True, capture_output=True, env=env, check=check)

        psql(f"CREATE SCHEMA {schema}")
        env["PGOPTIONS"] = f"-c search_path={schema}"
        try:
            psql("""CREATE TABLE llm_kiro_accounts (account_name text PRIMARY KEY, created_at_ms bigint);
            CREATE TABLE llm_account_model_usage_rollups (provider_type text, account_name text,
              model text, credit_total numeric DEFAULT 0, credit_missing_events bigint DEFAULT 0,
              credit_history_complete boolean DEFAULT false, last_used_at_ms bigint,
              updated_at_ms bigint, PRIMARY KEY(provider_type,account_name,model));
            INSERT INTO llm_kiro_accounts VALUES ('account', 1);
            INSERT INTO llm_account_model_usage_rollups VALUES
              ('kiro','account','opus',0,0,false,20,20);""")
            sql, _ = prepare(export())
            psql(sql)
            psql(sql)
            self.assertEqual(psql("SELECT SUM(credit_total) FROM llm_account_model_usage_rollups").stdout.strip(), "0.3")
            psql("UPDATE llm_account_model_usage_rollups SET credit_total=1.3, last_used_at_ms=40 WHERE model='(unknown)'")
            self.assertNotEqual(psql(sql, check=False).returncode, 0)
            psql("UPDATE llm_account_model_usage_rollups SET last_used_at_ms=20")
            self.assertNotEqual(psql(sql, check=False).returncode, 0)
            self.assertEqual(psql("SELECT SUM(credit_total) FROM llm_account_model_usage_rollups").stdout.strip(), "1.3")
        finally:
            psql(f"DROP SCHEMA {schema} CASCADE")


if __name__ == "__main__":
    unittest.main()
