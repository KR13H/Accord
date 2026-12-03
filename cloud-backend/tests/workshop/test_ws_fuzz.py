"""Fuzzing (property-based, Hypothesis): thousands of random, malformed and hostile requests to every write endpoint.
Rule: the server must never crash (no 500) and never accept garbage."""
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from conftest import W, login_client

json_scalar = st.one_of(st.none(), st.booleans(), st.integers(min_value=-10**30, max_value=10**30),
                        st.floats(allow_nan=False, allow_infinity=False), st.text(max_size=60),
                        st.sampled_from(["", " ", "0", "-1", "1e309", "NaN", "null", "' OR 1=1 --", "<script>", "\x00", "₹", "१२३"]))
json_value = st.recursive(json_scalar, lambda inner: st.one_of(st.lists(inner, max_size=4), st.dictionaries(st.text(max_size=10), inner, max_size=4)), max_leaves=8)

FIELDS = {
    "/materials": ["name", "category", "unit", "opening_stock", "min_stock", "cost_per_unit", "supplier", "notes"],
    "/customers": ["name", "phone", "city", "notes"],
    "/orders": ["customer_id", "title", "total_amount", "status", "due_date", "notes"],
    "/workers": ["name", "phone", "trade", "pay_type", "rate", "upi_id"],
    "/payouts": ["worker_id", "amount", "purpose", "method", "utr", "bill_no", "bill_shop", "order_id", "paid_on", "note", "deduct_advance"],
    "/orders/1/payments": ["amount", "method", "paid_on", "note"],
    "/materials/1/moves": ["move_type", "quantity", "unit_cost", "order_id", "note", "shop_payment"],
    "/auth/users": ["username", "display_name", "password", "role"],
    "/auth/password": ["current_password", "new_password"],
    "/payouts/1/void": ["reason"],
}


def body_for(path):
    keys = FIELDS[path]
    return st.dictionaries(st.sampled_from(keys), json_value, max_size=len(keys))


@pytest.fixture(scope="module")
def fuzz_env(tmp_path_factory):
    import importlib
    import os

    from conftest import seed_users
    db = tmp_path_factory.mktemp("fuzz") / "fuzz.db"
    os.environ["WORKSHOP_DB_PATH"] = str(db)
    os.environ.pop("WORKSHOP_STATIC_DIR", None)
    import workshop_server
    importlib.reload(workshop_server)
    workshop_server.RATE_LIMITS.update(api=(10**9, 60), login=(10**9, 60))
    seed_users(workshop_server.get_conn)
    c = login_client(workshop_server.app, "owner_a")
    cust = c.post(f"{W}/customers", json={"name": "Seed"}).json()["item"]
    c.post(f"{W}/orders", json={"customer_id": cust["id"], "title": "Seed", "total_amount": 10**6})
    c.post(f"{W}/materials", json={"name": "Seed", "opening_stock": 10**5})
    w = c.post(f"{W}/workers", json={"name": "Seed"}).json()["id"]
    c.post(f"{W}/payouts", json={"worker_id": w, "amount": 1, "method": "cash"})
    return c


def make_fuzz_test(path, method="post"):
    @settings(max_examples=250, deadline=None, suppress_health_check=list(HealthCheck))
    @given(body=body_for(path))
    def _test(fuzz_env, body):
        r = fuzz_env.request(method.upper(), W + path, json=body)
        assert r.status_code < 500, (path, body, r.status_code, r.text[:200])
    _test.__doc__ = f"Fuzz {method.upper()} {path}: 250 random/hostile JSON bodies, server never crashes."
    return _test


for _p in FIELDS:
    globals()["test_fuzz_" + _p.strip("/").replace("/", "_").replace("1", "id")] = make_fuzz_test(_p)



@settings(max_examples=250, deadline=None, suppress_health_check=list(HealthCheck))
@given(body=st.dictionaries(st.sampled_from(["name", "category", "unit", "min_stock", "cost_per_unit", "supplier", "notes", "archived"]), json_value, max_size=6))
def test_fuzz_patch_material(fuzz_env, body):
    """Fuzz PATCH /materials/{id}: 250 random/hostile bodies, never a crash."""
    assert fuzz_env.patch(f"{W}/materials/1", json=body).status_code < 500


@settings(max_examples=250, deadline=None, suppress_health_check=list(HealthCheck))
@given(body=st.dictionaries(st.sampled_from(["title", "total_amount", "status", "stage", "due_date", "notes"]), json_value, max_size=6))
def test_fuzz_patch_order(fuzz_env, body):
    """Fuzz PATCH /orders/{id}: 250 random/hostile bodies, never a crash."""
    assert fuzz_env.patch(f"{W}/orders/1", json=body).status_code < 500


@settings(max_examples=300, deadline=None, suppress_health_check=list(HealthCheck))
@given(params=st.dictionaries(st.sampled_from(["limit", "only_due", "include_archived", "worker_id", "end", "month"]), st.text(max_size=30), max_size=4),
       path=st.sampled_from(["/materials", "/orders", "/payments", "/payouts", "/workers", "/summary", "/reports/weekly", "/export.csv", "/customers"]))
def test_fuzz_query_strings(fuzz_env, params, path):
    """Fuzz query strings on every GET endpoint: 300 random combinations, never a crash."""
    assert fuzz_env.get(W + path, params=params).status_code < 500


@settings(max_examples=300, deadline=None, suppress_health_check=list(HealthCheck))
@given(raw=st.binary(max_size=300))
def test_fuzz_raw_bytes(fuzz_env, raw):
    """Send 300 random raw byte bodies (broken JSON, binary junk) to a write endpoint: never a crash."""
    r = fuzz_env.post(f"{W}/payouts", content=raw, headers={"content-type": "application/json"})
    assert r.status_code < 500


@settings(max_examples=250, deadline=None, suppress_health_check=list(HealthCheck))
@given(body=st.dictionaries(st.sampled_from(["name", "phone", "trade", "pay_type", "rate", "upi_id", "active"]), json_value, max_size=6))
def test_fuzz_patch_worker(fuzz_env, body):
    """Fuzz PATCH /workers/{id}: 250 random/hostile bodies, never a crash."""
    assert fuzz_env.patch(f"{W}/workers/1", json=body).status_code < 500
