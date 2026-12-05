"""Generate golden test vectors shared by every SDK implementation.

Run with `make vectors` (or `uv run python testdata/gen_vectors.py`). The output
is deterministic (fixed seed), so a re-run must not change the committed files.

Outputs (in testdata/):
  bucketing_vectors.json   (salt, unit_id) -> xxhash64(salt + ":" + unit_id) % 10000
                           plus full-evaluation cases against a fixed snapshot
  chi2_sf_reference.json   scipy.stats.chi2.sf values, used to test the Go
                           chi-square helper that the statistical tests rely on

This file is an independent reference implementation of DESIGN.md §4 written
directly from the spec, not translated from the Go code.
"""

from __future__ import annotations

import json
import random
import string
from pathlib import Path

import xxhash
from scipy import stats

NUM_BUCKETS = 10_000
OUT = Path(__file__).resolve().parent
SEED = 20261204


def bucket(salt: str, unit_id: str) -> int:
    return xxhash.xxh64_intdigest((salt + ":" + unit_id).encode("utf-8"), seed=0) % NUM_BUCKETS


def random_text(rng: random.Random, alphabet: str, lo: int, hi: int) -> str:
    return "".join(rng.choice(alphabet) for _ in range(rng.randint(lo, hi)))


def bucketing_cases(rng: random.Random) -> list[dict]:
    salts = [
        "",
        "s",
        "layer-salt-home",
        "0123456789abcdef0123456789abcdef",
        "salt:with:colons",
        "盐",
    ]
    salts += [random_text(rng, string.hexdigits.lower(), 8, 32) for _ in range(14)]
    ids = ["", "0", "user-1", "user-2", "ünïcødé-👍", "x" * 300, "a" * 255, "b" * 256]
    cases = [{"salt": s, "unit_id": u} for s in salts[:6] for u in ids]
    alphabet = string.ascii_letters + string.digits + "-_.@"
    while len(cases) < 1000:
        cases.append({"salt": rng.choice(salts), "unit_id": random_text(rng, alphabet, 1, 40)})
    for c in cases:
        c["bucket"] = bucket(c["salt"], c["unit_id"])
    return cases


# Fixed snapshot in protojson form (abplatform.v1.ConfigSnapshot).
SNAPSHOT = {
    "version": "7",
    "holdouts": [
        {
            "id": "1",
            "key": "global-holdout",
            "salt": "holdout-salt-1",
            "unitType": "user_id",
            "range": {"start": 0, "end": 500},
        },
    ],
    "layers": [
        {
            "id": "1",
            "key": "home",
            "salt": "layer-salt-home",
            "experiments": [
                {
                    "id": "10",
                    "key": "exp-a",
                    "salt": "exp-salt-a",
                    "unitType": "user_id",
                    "allocation": [{"start": 0, "end": 3000}, {"start": 5000, "end": 6000}],
                    "variants": [
                        {
                            "id": "100",
                            "key": "control",
                            "isControl": True,
                            "split": {"start": 0, "end": 5000},
                            "payloadJson": '{"color":"blue"}',
                        },
                        {
                            "id": "101",
                            "key": "treatment",
                            "split": {"start": 5000, "end": 10000},
                            "payloadJson": '{"color":"green"}',
                        },
                    ],
                    "holdoutIds": ["1"],
                },
                {
                    "id": "11",
                    "key": "exp-b",
                    "salt": "exp-salt-b",
                    "unitType": "user_id",
                    "allocation": [{"start": 3000, "end": 5000}],
                    "variants": [
                        {
                            "id": "110",
                            "key": "control",
                            "isControl": True,
                            "split": {"start": 0, "end": 3334},
                        },
                        {"id": "111", "key": "t1", "split": {"start": 3334, "end": 6667}},
                        {"id": "112", "key": "t2", "split": {"start": 6667, "end": 10000}},
                    ],
                    "targeting": {
                        "op": "OP_OR",
                        "conditions": [
                            {
                                "attribute": "country",
                                "operator": "OPERATOR_IN",
                                "values": ["US", "CA"],
                            },
                        ],
                        "groups": [
                            {
                                "op": "OP_AND",
                                "conditions": [
                                    {
                                        "attribute": "platform",
                                        "operator": "OPERATOR_EQ",
                                        "values": ["ios"],
                                    },
                                    {
                                        "attribute": "age",
                                        "operator": "OPERATOR_NUM_GTE",
                                        "values": ["18"],
                                    },
                                ],
                            }
                        ],
                    },
                },
            ],
        },
        {
            "id": "2",
            "key": "search",
            "salt": "layer-salt-search",
            "experiments": [
                {
                    "id": "20",
                    "key": "exp-c",
                    "salt": "exp-salt-c",
                    "unitType": "device_id",
                    "allocation": [{"start": 0, "end": 10000}],
                    "variants": [
                        {
                            "id": "200",
                            "key": "control",
                            "isControl": True,
                            "split": {"start": 0, "end": 1000},
                        },
                        {"id": "201", "key": "treatment", "split": {"start": 1000, "end": 10000}},
                    ],
                }
            ],
        },
    ],
}


def in_range(b: int, r: dict) -> bool:
    return r["start"] <= b < r["end"]


def cond_matches(c: dict, attrs: dict) -> bool:
    if c["attribute"] not in attrs:
        return False  # missing attribute is false for every operator
    v = attrs[c["attribute"]]
    op = c["operator"]
    if op == "OPERATOR_EQ":
        return v == c["values"][0]
    if op == "OPERATOR_IN":
        return v in c["values"]
    if op == "OPERATOR_NUM_GTE":
        try:
            return float(v) >= float(c["values"][0])
        except ValueError:
            return False
    raise ValueError(f"reference evaluator does not implement {op}")


def group_matches(g: dict, attrs: dict) -> bool:
    results = [cond_matches(c, attrs) for c in g.get("conditions", [])]
    results += [group_matches(s, attrs) for s in g.get("groups", [])]
    return all(results) if g["op"] == "OP_AND" else any(results)


def evaluate(unit: dict) -> list[dict]:
    holdouts = {h["id"]: h for h in SNAPSHOT["holdouts"]}
    out = []
    for layer in SNAPSHOT["layers"]:
        for exp in layer["experiments"]:
            uid = unit["ids"].get(exp["unitType"])
            if not uid:
                continue
            lb = bucket(layer["salt"], uid)
            if not any(in_range(lb, r) for r in exp["allocation"]):
                continue
            held = False
            for hid in exp.get("holdoutIds", []):
                h = holdouts[hid]
                hu = unit["ids"].get(h["unitType"])
                if hu and in_range(bucket(h["salt"], hu), h["range"]):
                    held = True
            if held:
                continue
            if "targeting" in exp and not group_matches(exp["targeting"], unit["attrs"]):
                continue
            eb = bucket(exp["salt"], uid)
            v = next(v for v in exp["variants"] if in_range(eb, v["split"]))
            out.append({"experiment": exp["key"], "variant": v["key"]})
    return out


def eval_cases(rng: random.Random) -> list[dict]:
    cases = []
    for i in range(400):
        ids = {}
        if rng.random() < 0.95:
            ids["user_id"] = f"user-{i}"
        if rng.random() < 0.8:
            ids["device_id"] = f"dev-{rng.randrange(10**6)}"
        attrs = {}
        if rng.random() < 0.7:
            attrs["country"] = rng.choice(["US", "CA", "DE", "IN", "BR"])
        if rng.random() < 0.7:
            attrs["platform"] = rng.choice(["ios", "android", "web"])
        if rng.random() < 0.7:
            attrs["age"] = rng.choice(["15", "17", "18", "18.0", "30", "61", "unknown"])
        unit = {"ids": ids, "attrs": attrs}
        cases.append({**unit, "expected": evaluate(unit)})
    return cases


def chi2_reference() -> list[dict]:
    points = [
        (0.5, 1),
        (3.84, 1),
        (10.83, 1),
        (20.0, 1),
        (1.0, 2),
        (5.99, 2),
        (15.0, 3),
        (9999.0, 9999),
        (10300.0, 9999),
        (9650.0, 9999),
        (10500.0, 9999),
        (40.0, 30),
        (1e-6, 1),
        (100.0, 4),
    ]
    return [{"x": x, "df": df, "sf": float(stats.chi2.sf(x, df))} for x, df in points]


def main() -> None:
    rng = random.Random(SEED)
    vectors = {
        "spec": "bucket = xxhash64(salt + ':' + unit_id) % 10000, seed 0, UTF-8",
        "generator": "testdata/gen_vectors.py",
        "seed": SEED,
        "bucketing": bucketing_cases(rng),
        "snapshot": SNAPSHOT,
        "evaluation": eval_cases(rng),
    }
    (OUT / "bucketing_vectors.json").write_text(
        json.dumps(vectors, indent=1, ensure_ascii=False) + "\n"
    )
    (OUT / "chi2_sf_reference.json").write_text(json.dumps(chi2_reference(), indent=1) + "\n")
    n_in = sum(len(c["expected"]) > 0 for c in vectors["evaluation"])
    print(
        f"wrote {len(vectors['bucketing'])} bucketing cases, "
        f"{len(vectors['evaluation'])} evaluation cases ({n_in} in >=1 experiment)"
    )


if __name__ == "__main__":
    main()
