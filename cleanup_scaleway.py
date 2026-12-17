import hashlib
import json
import os
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# ==========================================
# CONFIGURATION
# ==========================================
SCW_BUCKET = (os.environ.get("SCW_BUCKET") or "media.streamlink.cloud").strip()
SCW_ENDPOINT = (os.environ.get("SCW_ENDPOINT") or "https://s3.fr-par.scw.cloud").strip()
SCW_REGION = (os.environ.get("SCW_REGION") or "fr-par").strip()
CDN_HOST = (os.environ.get("SCW_CDN_HOST") or "media.streamlink.cloud").strip().lower()
D1_DB_NAME = (os.environ.get("D1_DB_NAME") or "streamlink-db").strip()

DRY_RUN = (os.environ.get("DRY_RUN") or "true").strip().lower() in ("true", "1", "yes")
TARGET_FREE_GB = float(os.environ.get("TARGET_FREE_GB") or "2.5")
DELETE_MODE = (os.environ.get("DELETE_MODE") or "previews_only").strip().lower()  # previews_only | both
SORT_MODE = (os.environ.get("SORT_MODE") or "newest").strip().lower()  # newest | largest | oldest
SKIP_R2_CACHED = (os.environ.get("SKIP_R2_CACHED") or "false").strip().lower() in ("true", "1", "yes")

D1_PAGE_SIZE = 5000
SQL_IN_CHUNK = 50
TARGET_FREE_BYTES = int(TARGET_FREE_GB * 1_000_000_000)

if DELETE_MODE not in ("previews_only", "both"):
    raise ValueError(f"Invalid DELETE_MODE: {DELETE_MODE}")
if SORT_MODE not in ("newest", "largest", "oldest"):
    raise ValueError(f"Invalid SORT_MODE: {SORT_MODE}")

def log(msg):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {msg}")

def fmt_size(num_bytes):
    gb = num_bytes / 1_000_000_000
    gib = num_bytes / (1024 ** 3)
    return f"{gb:.2f} GB ({gib:.2f} GiB)"

def sql_str(value):
    return "'" + str(value).replace("'", "''") + "'"

def create_s3_client():
    os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
    os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")

    access_key = (os.environ.get("SCW_ACCESS_KEY") or "").strip()
    secret_key = (os.environ.get("SCW_SECRET_KEY") or "").strip()
    if not access_key or not secret_key:
        raise RuntimeError("SCW_ACCESS_KEY or SCW_SECRET_KEY missing from environment.")

    return boto3.client(
        "s3",
        region_name=SCW_REGION,
        endpoint_url=SCW_ENDPOINT,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )

def list_all_scaleway_objects(s3):
    log(f"Scanning Scaleway bucket '{SCW_BUCKET}' via ListObjectsV2...")
    s3_sizes = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=SCW_BUCKET):
        for obj in page.get("Contents", []):
            s3_sizes[obj["Key"]] = int(obj["Size"])
    total_bytes = sum(s3_sizes.values())
    log(f"Bucket total: {len(s3_sizes):,} objects | {fmt_size(total_bytes)}")
    return s3_sizes, total_bytes

def run_d1_query(sql):
    res = subprocess.run(
        ["wrangler", "d1", "execute", D1_DB_NAME, "--remote", "--command", sql, "--json"],
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        raise RuntimeError(f"D1 query failed: {(res.stderr or res.stdout)[:500]}")
    raw = res.stdout.strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        start = raw.find("[\n")
        if start == -1:
            start = raw.find("[{")
        if start == -1:
            start = raw.find("{")
        parsed = json.loads(raw[start:]) if start != -1 else []
    if isinstance(parsed, list):
        return parsed[0].get("results", []) if parsed else []
    return parsed.get("results", [])

def fetch_scaleway_rows_from_d1():
    log(f"Querying D1 '{D1_DB_NAME}' for rows referencing https://{CDN_HOST}/...")
    prefix_like = sql_str(f"https://{CDN_HOST}/%")
    prefix_http_like = sql_str(f"http://{CDN_HOST}/%")
    all_rows = []
    last_hash = None

    while True:
        cursor_clause = f"AND hash > {sql_str(last_hash)}" if last_hash is not None else ""
        sql = f"""
            SELECT hash, target_url, thumbnail, preview_animation, created_at
            FROM global_assets
            WHERE (
                preview_animation LIKE {prefix_like}
                OR thumbnail LIKE {prefix_like}
                OR preview_animation LIKE {prefix_http_like}
                OR thumbnail LIKE {prefix_http_like}
            )
            {cursor_clause}
            ORDER BY hash ASC
            LIMIT {D1_PAGE_SIZE};
        """
        rows = run_d1_query(sql)
        if not rows:
            break
        all_rows.extend(rows)
        last_hash = rows[-1]["hash"]
        log(f"  Fetched {len(all_rows):,} matching D1 rows so far...")
        if len(rows) < D1_PAGE_SIZE:
            break

    return all_rows

def url_to_key(url, s3_sizes):
    if not url or not isinstance(url, str):
        return None
    parsed = urllib.parse.urlparse(url.strip())
    if parsed.netloc.lower() != CDN_HOST:
        return None
    raw_key = parsed.path.lstrip("/")
    if raw_key in s3_sizes:
        return raw_key
    decoded_key = urllib.parse.unquote(raw_key)
    if decoded_key in s3_sizes:
        return decoded_key
    return None

def check_r2_cached(target_url):
    if not target_url or not target_url.startswith("magnet:"):
        return False
    digest = hashlib.md5(target_url.encode("utf-8")).hexdigest()
    r2_url = f"https://cdn.streamlink.cloud/assets/torrents/{digest[:2]}/{digest}.json"
    req = urllib.request.Request(
        r2_url,
        method="HEAD",
        headers={"User-Agent": "StreamLink-Scaleway-Cleanup/1.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            return resp.status == 200
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        return None
    except Exception:
        return None

def delete_s3_keys(s3, keys):
    deleted = set()
    failed = []
    key_list = list(keys)
    use_single_fallback = False

    for i in range(0, len(key_list), 1000):
        chunk = key_list[i:i + 1000]
        if not use_single_fallback:
            try:
                resp = s3.delete_objects(
                    Bucket=SCW_BUCKET,
                    Delete={"Objects": [{"Key": k} for k in chunk], "Quiet": False},
                )
                for obj in resp.get("Deleted", []):
                    if "Key" in obj:
                        deleted.add(obj["Key"])
                for err in resp.get("Errors", []):
                    failed.append((err.get("Key"), err.get("Code"), err.get("Message")))
                log(f"  DeleteObjects chunk {i // 1000 + 1}: {len(deleted):,} confirmed deleted so far")
                continue
            except ClientError as e:
                err_code = e.response.get("Error", {}).get("Code", "")
                err_msg = str(e)
                if any(tok in err_msg for tok in ("Content-MD5", "InvalidRequest", "BadDigest", "checksum", "Checksum")):
                    log(f"  Batch DeleteObjects rejected ({err_code}); falling back to threaded delete_object...")
                    use_single_fallback = True
                else:
                    raise

        def _del_one(k):
            try:
                s3.delete_object(Bucket=SCW_BUCKET, Key=k)
                return k, None
            except Exception as ex:
                return k, str(ex)

        with ThreadPoolExecutor(max_workers=16) as pool:
            for k, err in pool.map(_del_one, chunk):
                if err is None:
                    deleted.add(k)
                else:
                    failed.append((k, "DELETE_ERROR", err))
        log(f"  Fallback delete chunk {i // 1000 + 1}: {len(deleted):,} confirmed deleted so far")

    return deleted, failed

def build_sql_statements(preview_reset_hashes, thumb_reset_hashes):
    both_hashes = sorted(preview_reset_hashes & thumb_reset_hashes)
    preview_only = sorted(preview_reset_hashes - set(both_hashes))
    thumb_only = sorted(thumb_reset_hashes - set(both_hashes))
    stmts = []

    for label, hashes, set_clause in [
        ("both", both_hashes, "preview_animation = NULL, thumbnail = NULL"),
        ("preview_only", preview_only, "preview_animation = NULL"),
        ("thumb_only", thumb_only, "thumbnail = NULL"),
    ]:
        for i in range(0, len(hashes), SQL_IN_CHUNK):
            chunk = hashes[i:i + SQL_IN_CHUNK]
            in_list = ", ".join(sql_str(h) for h in chunk)
            stmts.append(f"UPDATE global_assets SET {set_clause} WHERE hash IN ({in_list});")
        if hashes:
            log(f"  SQL group '{label}': {len(hashes):,} rows")

    return stmts

def main():
    log(
        f"Starting Scaleway cleanup | DRY_RUN={DRY_RUN} | DELETE_MODE={DELETE_MODE} "
        f"| SORT_MODE={SORT_MODE} | TARGET_FREE_GB={TARGET_FREE_GB} | SKIP_R2_CACHED={SKIP_R2_CACHED}"
    )

    s3 = create_s3_client()
    s3_sizes, total_bucket_bytes = list_all_scaleway_objects(s3)
    rows = fetch_scaleway_rows_from_d1()

    if not rows:
        log("No global_assets rows reference media.streamlink.cloud. Exiting.")
        return

    all_referenced_keys = set()
    all_preview_keys = set()
    all_thumb_keys = set()
    key_to_preview_hashes = defaultdict(set)
    key_to_thumb_hashes = defaultdict(set)
    batches = defaultdict(lambda: {
        "target_url": "",
        "preview_keys": set(),
        "thumb_keys": set(),
        "row_hashes": set(),
        "latest_created_at": "",
        "earliest_created_at": "9999-99-99",
    })

    for row in rows:
        h = row["hash"]
        target_url = row.get("target_url") or f"__hash__:{h}"
        created_at = str(row.get("created_at") or "")
        p_key = url_to_key(row.get("preview_animation"), s3_sizes)
        t_key = url_to_key(row.get("thumbnail"), s3_sizes)

        if p_key:
            all_referenced_keys.add(p_key)
            all_preview_keys.add(p_key)
            key_to_preview_hashes[p_key].add(h)
        if t_key:
            all_referenced_keys.add(t_key)
            all_thumb_keys.add(t_key)
            key_to_thumb_hashes[t_key].add(h)

        if not p_key and not t_key:
            continue

        b = batches[target_url]
        b["target_url"] = target_url
        b["row_hashes"].add(h)
        if p_key:
            b["preview_keys"].add(p_key)
        if t_key:
            b["thumb_keys"].add(t_key)
        if created_at > b["latest_created_at"]:
            b["latest_created_at"] = created_at
        if created_at and created_at < b["earliest_created_at"]:
            b["earliest_created_at"] = created_at

    orphan_keys = set(s3_sizes.keys()) - all_referenced_keys
    orphan_bytes = sum(s3_sizes[k] for k in orphan_keys)
    preview_total_bytes = sum(s3_sizes[k] for k in all_preview_keys)
    thumb_total_bytes = sum(s3_sizes[k] for k in all_thumb_keys)

    log(f"Matched D1 preview objects: {len(all_preview_keys):,} | {fmt_size(preview_total_bytes)}")
    log(f"Matched D1 poster objects:  {len(all_thumb_keys):,} | {fmt_size(thumb_total_bytes)}")
    log(f"Unreferenced (orphan) objs: {len(orphan_keys):,} | {fmt_size(orphan_bytes)} (NOT deleted automatically)")

    batch_list = []
    for b in batches.values():
        keys = b["preview_keys"] if DELETE_MODE == "previews_only" else (b["preview_keys"] | b["thumb_keys"])
        if not keys:
            continue
        b["target_keys"] = keys
        b["target_bytes"] = sum(s3_sizes[k] for k in keys)
        batch_list.append(b)

    if SORT_MODE == "largest":
        batch_list.sort(key=lambda b: b["target_bytes"], reverse=True)
    elif SORT_MODE == "oldest":
        batch_list.sort(key=lambda b: b["earliest_created_at"])
    else:
        batch_list.sort(key=lambda b: b["latest_created_at"], reverse=True)

    selected_batches = []
    selected_keys = set()
    selected_bytes = 0
    r2_cached_selected = 0
    r2_skipped = 0

    for i in range(0, len(batch_list), 50):
        if selected_bytes >= TARGET_FREE_BYTES:
            break
        wave = batch_list[i:i + 50]
        with ThreadPoolExecutor(max_workers=12) as pool:
            r2_statuses = list(pool.map(lambda b: check_r2_cached(b["target_url"]), wave))

        for b, r2_hit in zip(wave, r2_statuses):
            if selected_bytes >= TARGET_FREE_BYTES:
                break
            if SKIP_R2_CACHED and r2_hit is not False:
                r2_skipped += 1
                continue
            b["r2_cached"] = r2_hit
            if r2_hit is True:
                r2_cached_selected += 1
            new_keys = b["target_keys"] - selected_keys
            if not new_keys:
                continue
            added_bytes = sum(s3_sizes[k] for k in new_keys)
            selected_keys.update(new_keys)
            selected_bytes += added_bytes
            selected_batches.append(b)

    projected_bytes = max(0, total_bucket_bytes - selected_bytes)
    log(
        f"Selected {len(selected_batches):,} target_url batches "
        f"| {len(selected_keys):,} objects | freeing {fmt_size(selected_bytes)} "
        f"| projected bucket: {fmt_size(projected_bytes)}"
    )
    if r2_cached_selected > 0:
        log(
            f"⚠️ {r2_cached_selected:,} selected batch(es) already have an R2 JSON on cdn.streamlink.cloud. "
            f"storage.service.js will keep serving baked media.streamlink.cloud URLs for those until their R2 JSON is refreshed/deleted."
        )
    if SKIP_R2_CACHED and r2_skipped > 0:
        log(f"Skipped {r2_skipped:,} R2-cached or unknown batch(es).")
    if selected_bytes < TARGET_FREE_BYTES:
        log(
            f"⚠️ Only found {fmt_size(selected_bytes)} under mode '{DELETE_MODE}' "
            f"(target was {TARGET_FREE_GB:.2f} GB). Try DELETE_MODE=both or SKIP_R2_CACHED=false."
        )

    plan_preview_hashes = set()
    plan_thumb_hashes = set()
    for k in selected_keys:
        plan_preview_hashes.update(key_to_preview_hashes.get(k, ()))
        if DELETE_MODE == "both":
            plan_thumb_hashes.update(key_to_thumb_hashes.get(k, ()))

    sample = [
        {
            "target_url_prefix": b["target_url"][:64],
            "objects": len(b["target_keys"]),
            "mb": round(b["target_bytes"] / 1_000_000, 2),
            "latest_created_at": b["latest_created_at"],
            "r2_cached": b.get("r2_cached"),
        }
        for b in selected_batches[:25]
    ]
    log("First selected batches:")
    for item in sample[:10]:
        log(f"  - {item['target_url_prefix']} | {item['objects']} obj | {item['mb']} MB | r2={item['r2_cached']}")

    plan = {
        "dry_run": DRY_RUN,
        "delete_mode": DELETE_MODE,
        "sort_mode": SORT_MODE,
        "target_free_gb": TARGET_FREE_GB,
        "skip_r2_cached": SKIP_R2_CACHED,
        "bucket_objects_before": len(s3_sizes),
        "bucket_bytes_before": total_bucket_bytes,
        "orphan_objects": len(orphan_keys),
        "orphan_bytes": orphan_bytes,
        "selected_batches": len(selected_batches),
        "selected_objects": len(selected_keys),
        "selected_bytes": selected_bytes,
        "projected_bytes_after": projected_bytes,
        "r2_cached_selected_batches": r2_cached_selected,
        "sample_batches": sample,
    }
    with open("cleanup-plan.json", "w", encoding="utf-8") as f:
        json.dump(plan, f, indent=2)

    if DRY_RUN:
        preview_stmts = build_sql_statements(plan_preview_hashes, plan_thumb_hashes)
        with open("cleanup-updates.sql", "w", encoding="utf-8") as f:
            f.write("\n".join(preview_stmts) + ("\n" if preview_stmts else ""))
        log(f"DRY RUN complete. Would run {len(preview_stmts):,} SQL statement(s). Zero files deleted.")
        return

    if not selected_keys:
        log("Nothing to delete. Exiting.")
        return

    log(f"Deleting {len(selected_keys):,} objects from Scaleway...")
    deleted_keys, failed_deletes = delete_s3_keys(s3, SCW_BUCKET, selected_keys)
    log(f"Scaleway delete finished: {len(deleted_keys):,} deleted | {len(failed_deletes):,} failed")

    if failed_deletes:
        with open("cleanup-failures.json", "w", encoding="utf-8") as f:
            json.dump(failed_deletes[:500], f, indent=2)

    if not deleted_keys:
        raise RuntimeError("Zero Scaleway objects were confirmed deleted; skipping D1 update.")

    confirmed_preview_hashes = set()
    confirmed_thumb_hashes = set()
    for k in deleted_keys:
        confirmed_preview_hashes.update(key_to_preview_hashes.get(k, ()))
        if DELETE_MODE == "both":
            confirmed_thumb_hashes.update(key_to_thumb_hashes.get(k, ()))

    sql_stmts = build_sql_statements(confirmed_preview_hashes, confirmed_thumb_hashes)
    with open("cleanup-updates.sql", "w", encoding="utf-8") as f:
        f.write("\n".join(sql_stmts) + ("\n" if sql_stmts else ""))

    if sql_stmts:
        log(f"Executing {len(sql_stmts):,} UPDATE statement(s) against D1 '{D1_DB_NAME}'...")
        res = subprocess.run(
            ["wrangler", "d1", "execute", D1_DB_NAME, "--remote", "--file", "cleanup-updates.sql", "--yes"],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            raise RuntimeError(f"D1 update failed: {(res.stderr or res.stdout)[:1000]}")
        log("D1 updates completed successfully.")

    freed_bytes = sum(s3_sizes[k] for k in deleted_keys)
    log(f"Done. Freed {fmt_size(freed_bytes)} | estimated remaining: {fmt_size(max(0, total_bucket_bytes - freed_bytes))}")

if __name__ == "__main__":
    main()
