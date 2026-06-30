"""Unit tests for deterministic name generators — no DB required."""

from jobs.silver.dim_store import _stable_store_name
from jobs.silver.dim_product import _stable_product_name


# ── dim_store ────────────────────────────────────────────────────────────────

def test_store_name_is_deterministic():
    assert _stable_store_name("New York") == _stable_store_name("New York")


def test_different_locations_get_different_names():
    assert _stable_store_name("New York") != _stable_store_name("Los Angeles")


def test_store_name_is_nonempty():
    assert _stable_store_name("London").strip() != ""


def test_store_name_stable_across_calls():
    name = _stable_store_name("Paris")
    for _ in range(5):
        assert _stable_store_name("Paris") == name


# ── dim_product ──────────────────────────────────────────────────────────────

def test_product_name_is_deterministic():
    assert _stable_product_name("PROD001") == _stable_product_name("PROD001")


def test_different_codes_get_different_names():
    assert _stable_product_name("PROD001") != _stable_product_name("PROD002")


def test_product_name_is_nonempty():
    assert _stable_product_name("X99").strip() != ""


def test_product_name_stable_across_calls():
    name = _stable_product_name("SKU-42")
    for _ in range(5):
        assert _stable_product_name("SKU-42") == name


# ── cross-domain: store and product seeds don't collide ──────────────────────

def test_store_and_product_same_key_get_different_names():
    # "ABC" as a store vs "ABC" as a product must produce different names
    # because they use different hash prefixes ("store-ABC" vs "product-ABC").
    assert _stable_store_name("ABC") != _stable_product_name("ABC")
