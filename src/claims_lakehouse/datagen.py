"""Synthetic claims landing-file generator. All data is fabricated.

Batch 1: baseline schema.
Batch 2: schema drift (new `telehealth_flag` column), late updates to batch-1 claims,
         exact duplicates, and deliberately bad rows (null key, negative amount, bad date, bad status).
"""
import json
import random
from datetime import date, timedelta
from pathlib import Path

TENANTS = [f"T{i:02d}" for i in range(1, 6)]


def _claim(i: int, rng: random.Random, tenant: str) -> dict:
    svc = date(2025, 1, 1) + timedelta(days=rng.randint(0, 540))
    billed = round(rng.gammavariate(2.0, 140), 2)
    status = rng.choices(["PAID", "PENDING", "DENIED", "ADJUSTED"], [72, 15, 8, 5])[0]
    return {
        "claim_id": f"CLM{i:07d}", "tenant_id": tenant, "member_id": f"M{rng.randint(1, 4000):06d}",
        "service_date": svc.isoformat(), "program_code": rng.choice(["PRENATAL", "POSTPARTUM", "INFANT", "CARE_COORD"]),
        "claim_status": status, "billed_amount": billed,
        "paid_amount": round(billed * rng.uniform(0.7, 1.0), 2) if status in ("PAID", "ADJUSTED") else 0.0,
        "updated_at": f"{(svc + timedelta(days=rng.randint(1, 20))).isoformat()} 00:00:00",
    }


def generate(out_dir: str | Path, n_per_tenant: int = 400, seed: int = 7) -> dict:
    rng = random.Random(seed)
    out = Path(out_dir)
    stats = {}
    n = 0
    base = {}
    for t in TENANTS:
        rows = []
        for _ in range(n_per_tenant):
            n += 1
            rows.append(_claim(n, rng, t))
        base[t] = rows
        d = out / "batch_001"; d.mkdir(parents=True, exist_ok=True)
        (d / f"{t}.json").write_text("\n".join(json.dumps(r) for r in rows))
    stats["batch_001_rows"] = n_per_tenant * len(TENANTS)

    b2_rows = 0
    for t in TENANTS:
        rows = []
        # late updates: ~10% of earlier claims get a newer status/amount
        for r in rng.sample(base[t], n_per_tenant // 10):
            u = dict(r); u["claim_status"] = "ADJUSTED"; u["paid_amount"] = round(r["billed_amount"] * 0.9, 2)
            u["updated_at"] = "2026-03-01 00:00:00"; u["telehealth_flag"] = rng.choice([True, False])
            rows.append(u)
        rows.extend(dict(r) for r in rows[:5])  # exact duplicates
        for _ in range(n_per_tenant // 4):       # new claims with the new column
            n += 1
            c = _claim(n, rng, t); c["telehealth_flag"] = rng.choice([True, False]); rows.append(c)
        # bad rows
        bad = _claim(n + 100000, rng, t); bad["claim_id"] = None; rows.append(bad)
        bad = _claim(n + 100001, rng, t); bad["billed_amount"] = -50.0; rows.append(bad)
        bad = _claim(n + 100002, rng, t); bad["service_date"] = "not-a-date"; rows.append(bad)
        bad = _claim(n + 100003, rng, t); bad["claim_status"] = "UNKNOWN"; rows.append(bad)
        d = out / "batch_002"; d.mkdir(parents=True, exist_ok=True)
        (d / f"{t}.json").write_text("\n".join(json.dumps(r) for r in rows))
        b2_rows += len(rows)
    stats["batch_002_rows"] = b2_rows
    stats["bad_rows_per_tenant"] = 4
    return stats


if __name__ == "__main__":
    import sys
    print(generate(sys.argv[1] if len(sys.argv) > 1 else "data/landing"))
