"""Unit tests for the SCD2 change-detection helper — no DB required."""

from utils import scd2_changes as _scd2_changes


def test_all_new_when_existing_empty():
    incoming = {"NYC": "Acme Corp", "LAX": "Globex"}
    new, changed = _scd2_changes(incoming, {})
    assert set(new) == {"NYC", "LAX"}
    assert changed == []


def test_no_changes_when_identical():
    state = {"NYC": "Acme Corp"}
    new, changed = _scd2_changes(state, state.copy())
    assert new == []
    assert changed == []


def test_changed_key_detected():
    new, changed = _scd2_changes({"NYC": "New Name"}, {"NYC": "Old Name"})
    assert new == []
    assert changed == ["NYC"]


def test_new_and_changed_mixed():
    existing = {"NYC": "Old Name"}
    incoming = {"NYC": "New Name", "LAX": "Globex"}
    new, changed = _scd2_changes(incoming, existing)
    assert set(new) == {"LAX"}
    assert changed == ["NYC"]


def test_removed_key_not_reported():
    # Removals are handled separately; _scd2_changes only returns new/changed.
    existing = {"NYC": "Acme", "LAX": "Globex"}
    incoming = {"NYC": "Acme"}   # LAX dropped from source
    new, changed = _scd2_changes(incoming, existing)
    assert new == []
    assert changed == []


def test_unchanged_key_not_reported():
    existing = {"NYC": "Acme", "LAX": "Globex"}
    incoming = {"NYC": "Acme", "LAX": "Globex", "SFO": "Initech"}
    new, changed = _scd2_changes(incoming, existing)
    assert new == ["SFO"]
    assert changed == []


def test_tuple_values_changed():
    # dim_product tracks (name, category_id) tuples — category change detected.
    existing = {"P001": ("Widget", 1)}
    incoming = {"P001": ("Widget", 2)}
    new, changed = _scd2_changes(incoming, existing)
    assert new == []
    assert changed == ["P001"]


def test_tuple_values_unchanged():
    existing = {"P001": ("Widget", 1)}
    incoming = {"P001": ("Widget", 1)}
    new, changed = _scd2_changes(incoming, existing)
    assert new == []
    assert changed == []


def test_tuple_name_and_category_both_change():
    existing = {"P001": ("Widget", 1)}
    incoming = {"P001": ("Gadget", 2)}
    new, changed = _scd2_changes(incoming, existing)
    assert changed == ["P001"]


def test_empty_incoming():
    new, changed = _scd2_changes({}, {"NYC": "Acme"})
    assert new == []
    assert changed == []
