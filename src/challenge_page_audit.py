"""Independently reconstruct the no-WAL control's per-batch decisions."""
from collections import Counter
import gzip
import json
from math import isfinite


def _read(path):
    return json.loads(path.read_text())


def _require(condition, detail):
    if not condition:
        raise ValueError(f"Guarded-page evidence mismatch: {detail}")


def _refusal(row, binding):
    if (not isinstance(row, dict)
            or any(type(row.get(k)) is not int or not 0 <= row[k] < 2**63
                   for k in ("block", "lo", "hi", "xmax"))
            or any(not isinstance(row.get(k), str) for k in ("origin", "relation", "value"))):
        return "malformed"
    if row["origin"] != binding["origin"]:
        return "origin"
    if row["relation"] != binding["relation"]:
        return "relation"
    if row["xmax"] != 0:
        return "xmax"
    if not binding["floor"] <= row["lo"] <= row["hi"] <= binding["replay_end"]:
        return "bracket"
    return None


def _check_activation(page, metrics, binding):
    stage, winner = page["staged"], page["winner"]
    promotion = metrics["promotion"]
    lines = [row.split() for row in promotion["history"].splitlines()
             if row.strip() and not row.lstrip().startswith("#")]
    parent, lsn = lines[-1][:2]
    high, low = [int(x, 16) for x in lsn.split("/")]
    _require(int(parent) == promotion["origin_tli"] < promotion["target_tli"]
             and (high << 32) + low == promotion["fork_lsn"], "history")
    _require(binding["epoch"] == metrics["epoch"] and binding["complete"] is False
             and binding["changed"] == {} and binding["replay_end"] == promotion["ancestor_end"],
             "binding")
    valid = False
    if "error" not in stage and "error" not in winner:
        lock = winner["lock"]
        valid = bool(
            lock and type(lock[0]) is int and lock[0] > 0 and lock[1:] == ["ShareLock", True]
            and metrics["target_fence"] is True and lock[0] == metrics["target_fence_pid"]
            and winner["old_primary_stopped"] and stage["instance"] == winner["instance"]
            and len(stage["instance"]["digest"]) == 64 and stage["instance"]["postmaster_pid"] > 0
            and stage["source"]["system_identifier"] == winner["instance"]["system_identifier"]
            and stage["receiver"] == stage["assigned_sender"]
            and stage["receiver"][2] == stage["source"]["timeline"] == promotion["origin_tli"]
            and stage["standby_relation"] == stage["source"]["relation"] == binding["relation"]
            and all(stage[k] == binding[k] for k in ("floor", "origin", "relation"))
            and promotion["ancestor_end"] == promotion["replay_end"] == promotion["fork_lsn"])
    _require(winner["verified"] == valid, "promotion admission")
    pub = page["publication"]
    start, ack, activate = pub["started_s"], pub["published_s"], metrics["activated_s"]
    _require(isfinite(start) and metrics["write_ack_s"] <= start <= metrics["resource_finished_s"],
             "publication start")
    _require((ack is not None) == (valid and pub["error"] is None), "publication result")
    if ack is not None:
        _require(isfinite(ack) and start <= ack <= metrics["resource_finished_s"], "publication ack")
    if activate is not None:
        _require(ack is not None and ack <= activate <= metrics["service_finished_s"], "activation")


def audit_page(path, metrics, observed, oracle):
    """Use scored offer batches, filled receipts, raw owner replies and measured SQL probes."""
    page = _read(path / "page.json")
    background = _read(path / "background.json")
    serving = _read(path / "serving.json")
    binding = background["binding"]
    _require(metrics["arm"] == "page" and background["result"] is None
             and not background["summaries"] and not (path / "decoded-attempts.json").exists(),
             "unexpected WAL attempt")
    _check_activation(page, metrics, binding)
    with gzip.open(path / "receipts.json.gz", "rt") as stream:
        receipts = json.load(stream)
    owners, sql, probes = (iter(serving["geode"]), iter(serving["sql"]), iter(page["page_batches"]))
    memo, page_memo = {}, {}
    archived_lsns = page["page_lsns"]
    counts = dict.fromkeys(("memo_hits", "geode_queries", "geode_keys", "first_before", "first_after",
                            "first_certified", "page_probes", "page_probe_queries", "first_sql"), 0)
    refused = Counter()
    activated = metrics["activated_s"]
    _require(len(observed) == len(serving["batches"]), "number of completed batches")
    for (done, paths), batch in zip(observed, serving["batches"], strict=True):
        first = [key for key in paths if key not in memo]
        starts = batch["started_s"]
        active = activated is not None and starts >= activated
        _require(list(paths) == batch["keys"] and batch["first"] == first
                 and metrics["service_started_s"] <= starts <= done
                 and batch["uses_page"] == active and batch["uses_proof"] is False,
                 "first-key set, start or activation")
        counts["memo_hits"] += len(paths) - len(first)
        counts["first_after" if active else "first_before"] += len(first)
        certified = {}
        if first and active:
            owner = next(owners, None)
            _require(owner and owner["epoch"] == binding["epoch"] and owner["mode"] == "raw"
                     and owner["keys"] == first and set(owner["result"]) == set(first), "raw request")
            counts["geode_queries"] += 1
            counts["geode_keys"] += len(first)
            eligible = {}
            for key in first:
                row = owner["result"][key]
                _require(row["epoch"] == binding["epoch"] and row["member"] in {"member-a", "member-b"}
                         and row["certified"] is False and row["value"] is None, f"owner {key}")
                if key not in receipts:
                    _require(row["reason"] == "missing-entry" and "receipt" not in row, "missing key")
                    refused["missing-entry"] += 1
                    continue
                _require(row["reason"] == "raw" and row["receipt"] == receipts[key], f"receipt {key}")
                reason = _refusal(receipts[key], binding)
                if reason:
                    refused[reason] += 1
                else:
                    eligible[key] = receipts[key]
            needed = {row["block"] for row in eligible.values()} - page_memo.keys()
            if needed:
                blocks = next(probes, None)
                _require(blocks and len(blocks) == len(needed) and set(blocks) == needed,
                         "page batch does not contain exactly the newly needed pages")
                for block in blocks:
                    lsn = archived_lsns[str(block)]
                    _require(lsn is None or type(lsn) is int and lsn >= 0, "page header")
                    page_memo[block] = lsn
                counts["page_probes"] += len(blocks)
                counts["page_probe_queries"] += 1
            for key, row in eligible.items():
                lsn = page_memo[row["block"]]
                if lsn is not None and 0 < lsn <= row["lo"]:
                    _require(row["value"] == oracle[key], f"positive certificate {key}")
                    certified[key] = row["value"]
                else:
                    refused["page-lsn"] += 1
        fallback = [key for key in first if key not in certified]
        if fallback:
            _require(next(sql, None) == fallback, "row SQL keys")
        counts["first_sql"] += len(fallback)
        counts["first_certified"] += len(certified)
        memo.update(dict.fromkeys(certified, "certified"))
        memo.update(dict.fromkeys(fallback, "source"))
        _require(all(memo[key] == route for key, route in paths.items()), "delivered route")
    _require(all(next(log, None) is None for log in (owners, sql, probes)), "extra batches")
    _require({str(k): v for k, v in page_memo.items()} == archived_lsns, "unused page evidence")
    _require(all(counts[k] == metrics[k] for k in ("memo_hits", "geode_keys", "geode_queries"))
             and counts["first_sql"] == metrics["source_revalidation_keys"]
             and len(serving["sql"]) == metrics["source_revalidation_queries"]
             and sum(lsn is not None for lsn in page_memo.values()) == metrics["source_page_blocks"]
             and counts["page_probes"] == metrics["source_page_blocks_requested"]
             and counts["page_probe_queries"] == metrics["source_page_queries"]
             and sum(refused.values()) + counts["first_certified"] == counts["geode_keys"],
             "route totals")
    return {**counts, "page_refusals": dict(refused)}
