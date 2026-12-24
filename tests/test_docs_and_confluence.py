"""These tests need no Spark."""
from datetime import datetime, timezone
from unittest.mock import MagicMock

from retail_lakehouse.catalog_docs import RunSummary, TableDoc, to_confluence, to_markdown
from retail_lakehouse.confluence import ConfluenceClient
from retail_lakehouse.quality import CheckResult


def summary():
    checks = [
        CheckResult("migration:source_to_bronze", "bronze.sales_raw", "error", True, "10", "10", "All rows landed."),
        CheckResult("share:no_customer_id", "silver.sales_lines", "warn", False, "35%", "at most 30%", "Guest <rows>"),
    ]
    tables = [TableDoc("silver.sales_lines", 1234567, [("invoice", "string"), ("line_amount", "decimal(18,3)")], "Clean lines")]
    return RunSummary("run_1", datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc), "test", tables, checks, ["Note A."])


def test_confluence_page_has_results_and_escapes_text():
    page = to_confluence(summary())
    assert "PASS" in page and "WARN" in page
    assert "1,234,567" in page
    assert "Guest &lt;rows&gt;" in page and "<rows>" not in page
    assert "1 of 2 checks passed" in page


def test_markdown_dictionary():
    md = to_markdown(summary())
    assert "| PASS | `migration:source_to_bronze`" in md
    assert "| `line_amount` | decimal(18,3) |" in md


def fake_response(payload, status=200):
    r = MagicMock()
    r.status_code = status
    r.json.return_value = payload
    r.content = b"x"
    return r


def client_with(responses):
    session = MagicMock()
    session.headers = {}
    session.request.side_effect = responses
    return ConfluenceClient("https://site.atlassian.net/wiki/", "me@example.com", "tok", session=session), session


def test_creates_page_when_missing():
    c, s = client_with([
        fake_response({"results": [{"id": "42"}]}),          # space lookup
        fake_response({"results": []}),                      # page lookup
        fake_response({"id": "900"}),                        # create
    ])
    assert c.upsert_page("RL", "Dictionary", "<p>x</p>")["id"] == "900"
    method, url = s.request.call_args.args
    assert method == "POST" and url == "https://site.atlassian.net/wiki/api/v2/pages"
    assert s.request.call_args.kwargs["json"]["spaceId"] == "42"


def test_updates_page_with_next_version():
    c, s = client_with([
        fake_response({"results": [{"id": "42"}]}),
        fake_response({"results": [{"id": "900", "version": {"number": 7}}]}),
        fake_response({"id": "900"}),
    ])
    c.upsert_page("RL", "Dictionary", "<p>x</p>", message="run_2")
    method, url = s.request.call_args.args
    body = s.request.call_args.kwargs["json"]
    assert method == "PUT" and url.endswith("/pages/900")
    assert body["version"] == {"number": 8, "message": "run_2"}
