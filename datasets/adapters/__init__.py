"""Adapters: one row per unit (datasets/frames.py) -> the platform's own
exposure and metric events, in the line format of ``sink/cmd/emit``.

The datasets have no timestamps; each adapter synthesizes them with a fixed
seed and documents how. Everything else (who is in which arm, every outcome)
is copied from the data.
"""

from datasets.adapters import cookie_cats, criteo, hillstrom

ADAPTERS = {
    "hillstrom": hillstrom.adapt,
    "cookie_cats": cookie_cats.adapt,
    "criteo_uplift": criteo.adapt,
}
