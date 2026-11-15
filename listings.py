"""Track units that are on the market ("listings" in docs/data.json).

A listing record looks like:
    {"unit": 144, "list_date": "2026-10-29", "asking_price": 509000,
     "status": "active", "status_date": "2026-10-29", "source": "manual"}

status is one of: active, pending, sold, withdrawn. A sold listing also carries
"sale_price". Standard library only, so the Redfin job can import it without the
database stack.
"""
from __future__ import annotations

from datetime import date
from typing import Optional

# The same listing can carry different dates by source (MLS vs public records vs
# what we saw on Zillow), so a listing within this many days counts as the same one.
LISTING_MATCH_DAYS = 45
# Don't add listings that ended long ago (Redfin history goes back decades);
# those are already represented by their sale records.
RECENT_ENDED_DAYS = 180

STATUSES = ("active", "pending", "sold", "withdrawn")


def classify_event(text: str) -> Optional[str]:
    """Map a Redfin property-history event label to listed / price_change /
    pending / withdrawn / sold, or None for anything else."""
    t = (text or "").lower()
    # "delisted" contains "listed", so check the ending events first.
    if any(k in t for k in ("delisted", "listing removed", "withdrawn", "expired", "cancel")):
        return "withdrawn"
    if "sold" in t:
        return "sold"
    if any(k in t for k in ("pending", "contingent", "under contract")):
        return "pending"
    if "price changed" in t or "price change" in t:
        return "price_change"
    if "listed" in t or "coming soon" in t:  # includes "Relisted"
        return "listed"
    return None


def latest_listing_from_events(events):
    """Build the unit's most recent listing from its history events.

    events: [{"date": "YYYY-MM-DD", "event": kind, "price": int|None}] in
    chronological order (same-day events in the order they happened).
    Returns a listing dict without unit/source, or None if the unit was never listed.
    """
    last_listed = None
    for i, e in enumerate(events):
        if e["event"] == "listed":
            last_listed = i
    if last_listed is None:
        return None

    start = events[last_listed]
    listing = {
        "list_date": start["date"],
        "asking_price": start.get("price"),
        "status": "active",
        "status_date": start["date"],
    }
    for e in events[last_listed + 1:]:
        kind = e["event"]
        if kind == "price_change" and e.get("price"):
            listing["asking_price"] = e["price"]
            listing["status_date"] = e["date"]
        elif kind == "pending":
            listing["status"] = "pending"
            listing["status_date"] = e["date"]
        elif kind == "withdrawn":
            listing["status"] = "withdrawn"
            listing["status_date"] = e["date"]
        elif kind == "sold":
            listing["status"] = "sold"
            listing["status_date"] = e["date"]
            if e.get("price"):
                listing["sale_price"] = e["price"]
    if not listing["asking_price"]:
        return None
    return listing


def _days_apart(a: str, b: str) -> int:
    return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)


def merge_listings(existing, unit_events, sales, today: str):
    """Fold freshly scraped history events and recorded sales into the listings list.

    existing: current data["listings"]
    unit_events: {unit: [events in chronological order]} from this run's page fetches
    sales: data["sales"]; a sale on or after an open listing's list date closes it
    Returns (listings, notes) where notes are short human-readable changes.
    """
    listings = [dict(l) for l in existing]
    notes = []

    for unit, events in sorted(unit_events.items()):
        found = latest_listing_from_events(events)
        if not found:
            continue
        match = next(
            (l for l in listings
             if l["unit"] == unit and _days_apart(l["list_date"], found["list_date"]) <= LISTING_MATCH_DAYS),
            None,
        )
        if match is None:
            ended_long_ago = (found["status"] in ("sold", "withdrawn")
                              and _days_apart(found["status_date"], today) > RECENT_ENDED_DAYS)
            if ended_long_ago:
                continue
            listings.append({"unit": unit, **found, "source": "redfin"})
            notes.append(f"Unit {unit} listed {found['list_date']} at ${found['asking_price']:,}"
                         + ("" if found["status"] == "active" else f" ({found['status']})"))
            continue

        # Keep the earliest list date we've seen (MLS usually reports first).
        if found["list_date"] < match["list_date"]:
            match["list_date"] = found["list_date"]
        if found["asking_price"] != match.get("asking_price"):
            notes.append(f"Unit {unit} asking price {_money(match.get('asking_price'))} -> "
                         f"${found['asking_price']:,}")
            match["asking_price"] = found["asking_price"]
        if found["status"] != match.get("status"):
            notes.append(f"Unit {unit} listing {match.get('status')} -> {found['status']}")
            match["status"] = found["status"]
            match["status_date"] = found["status_date"]
        if found.get("sale_price"):
            match["sale_price"] = found["sale_price"]

    # A sale recorded from any source (HOA, manual, Redfin) closes an open listing.
    for l in listings:
        if l["status"] not in ("active", "pending"):
            continue
        closing = sorted(
            (s for s in sales if s["unit"] == l["unit"] and s["date"] >= l["list_date"]),
            key=lambda s: s["date"],
        )
        if closing:
            s = closing[0]
            l["status"], l["status_date"], l["sale_price"] = "sold", s["date"], s["price"]
            notes.append(f"Unit {l['unit']} listing closed: sold {s['date']} for ${s['price']:,}")

    listings.sort(key=lambda l: (l["list_date"], l["unit"]))
    return listings, notes


def _money(v):
    return f"${v:,}" if v else "none"
