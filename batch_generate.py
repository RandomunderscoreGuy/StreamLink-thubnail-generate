import os
import subprocess
import urllib.request
import urllib.parse
import urllib.error
import json
import time
import hashlib
from datetime import datetime, timezone
import boto3
from botocore.config import Config

# ==========================================
# 1. HELPER FUNCTIONS & LOGGING
# ==========================================
def log(message):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {message}")

# ==========================================
# 2. CORE CONFIGURATION & HEADERS
# ==========================================
BEARER_TOKEN = os.environ.get("API_BEARER_TOKEN")
API_BASE_URL = "https://streamlink.cloud/api/"
D1_DB_NAME = "streamlink-db"
BATCH_SIZE = 10
TIMEOUT_SEC = 180

if not BEARER_TOKEN:
    log("❌ API_BEARER_TOKEN missing from environment variables!")
    exit(1)

headers = {
    "Authorization": f"Bearer {BEARER_TOKEN}",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9"
}

MAX_RUNTIME_SEC = 5.75 * 3600
ENGINE_START_TIME = time.time()
ACTIVE_STORAGE = (os.environ.get("ACTIVE_STORAGE") or "scaleway").strip().lower()

# ==========================================
# 3. MULTI-CLOUD STORAGE ADAPTERS
# ==========================================
class BaseStorageAdapter:
    def upload(self, local_path, s3_key, content_type):
        raise NotImplementedError()

class ScalewayAdapter(BaseStorageAdapter):
    def __init__(self):
        self.bucket = "media.streamlink.cloud"
        self.cdn_base = "https://media.streamlink.cloud"
        self.client = boto3.client(
            "s3",
            region_name="fr-par",
            endpoint_url="https://s3.fr-par.scw.cloud",
            aws_access_key_id=os.environ.get("SCW_ACCESS_KEY"),
            aws_secret_access_key=os.environ.get("SCW_SECRET_KEY"),
            config=Config(s3={"addressing_style": "path"})
        )

    def upload(self, local_path, s3_key, content_type):
        self.client.upload_file(
            local_path,
            self.bucket,
            s3_key,
            ExtraArgs={
                "ContentType": content_type,
                "StorageClass": "ONEZONE_IA",
                "CacheControl": "public, max-age=31536000, immutable"
            }
        )
        return f"{self.cdn_base}/{s3_key}"

class BackblazeAdapter(BaseStorageAdapter):
    def __init__(self):
        # Prevent modern boto3 (>=1.36) from sending unsupported checksum headers to B2
        os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
        os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")

        self.bucket = (os.environ.get("B2_BUCKET_NAME") or "sl-media-m2").strip()
        self.cdn_base = (os.environ.get("B2_CDN_BASE") or "https://media2.streamlink.cloud").strip().rstrip("/")
        endpoint = (os.environ.get("B2_ENDPOINT_URL") or "https://s3.us-east-005.backblazeb2.com").strip()
        if endpoint and not endpoint.startswith("http"):
            endpoint = f"https://{endpoint}"

        key_id = (os.environ.get("B2_KEY_ID") or "").strip()
        app_key = (os.environ.get("B2_APP_KEY") or "").strip()
        if not key_id or not app_key:
            log("❌ B2_KEY_ID or B2_APP_KEY missing from environment variables!")
            exit(1)

        # Auto-extract region from endpoint (e.g. s3.us-east-005.backblazeb2.com -> us-east-005)
        region = endpoint.split("s3.")[1].split(".")[0] if "s3." in endpoint else "us-east-005"

        self.client = boto3.client(
            "s3",
            region_name=region,
            endpoint_url=endpoint,
            aws_access_key_id=key_id,
            aws_secret_access_key=app_key,
            config=Config(s3={"addressing_style": "path"})
        )

    def upload(self, local_path, s3_key, content_type):
        self.client.upload_file(
            local_path,
            self.bucket,
            s3_key,
            ExtraArgs={
                "ContentType": content_type,
                "CacheControl": "public, max-age=31536000, immutable"
            }
        )
        return f"{self.cdn_base}/{s3_key}"

storage_engine = BackblazeAdapter() if ACTIVE_STORAGE == "b2" else ScalewayAdapter()

# ==========================================
# 4. DATABASE UPDATE HELPER (Primary Key Lookup)
# ==========================================
def update_db_status(raw_hash, status, poster_url=None, duration=0, res="NULL", codec="NULL", audio=2, is_hdr=0):
    safe_hash = raw_hash.replace("'", "''")
    safe_status = status.replace("'", "''")

    if status.startswith("FAILED") or status == "SKIPPED_NON_VIDEO":
        sql = (
            f"UPDATE global_assets "
            f"SET preview_animation = '{safe_status}', "
            f"migrated = CASE WHEN migrated = 1 THEN 2 ELSE 0 END "
            f"WHERE hash = '{safe_hash}';"
        )
    else:
        poster_val = f"'{poster_url.replace(chr(39), chr(39)*2)}'" if poster_url else "thumbnail"
        screenshots_val = "NULL" if poster_url else "screenshots"
        res_val = f"'{str(res).replace(chr(39), chr(39)*2)}'" if res != "NULL" else "NULL"
        codec_val = f"'{str(codec).replace(chr(39), chr(39)*2)}'" if codec != "NULL" else "NULL"

        sql = (
            f"UPDATE global_assets SET thumbnail = {poster_val}, screenshots = {screenshots_val}, "
            f"preview_animation = '{safe_status}', duration = {int(duration)}, "
            f"resolution = {res_val}, codec = {codec_val}, "
            f"audio_channels = {int(audio)}, is_hdr = {int(is_hdr)}, "
            f"migrated = CASE WHEN migrated = 1 THEN 2 ELSE 0 END "
            f"WHERE hash = '{safe_hash}';"
        )

    subprocess.run(
        ["wrangler", "d1", "execute", D1_DB_NAME, "--remote", "--command", sql],
        stdout=subprocess.DEVNULL
    )

# ==========================================
# 5. CONTINUOUS ENGINE LOOP
# ==========================================
log(f"🚀 Starting Continuous 6-Hour Preview Engine (V2 HQ Edition - WebP & MP4 | Storage: {ACTIVE_STORAGE.upper()})...")

FFMPEG_NET_FLAGS = [
    "-user_agent", headers["User-Agent"],
    "-reconnect", "1",
    "-reconnect_at_eof", "1",
    "-reconnect_streamed", "1",
    "-reconnect_delay_max", "5"
]

while True:
    if (time.time() - ENGINE_START_TIME) >= MAX_RUNTIME_SEC:
        log("⏳ Safety time limit reached. Gracefully exiting.")
        exit(0)

    completed_updates = []

    log("🔍 Querying D1 database for pending files...")
    fetch_sql = f"""
        SELECT hash, target_url, name, size, provider_file_id
        FROM global_assets
        WHERE preview_animation IS NULL
        ORDER BY created_at DESC
        LIMIT {BATCH_SIZE};
    """

    result = subprocess.run(
        ["wrangler", "d1", "execute", D1_DB_NAME, "--remote", "--command", fetch_sql, "--json"],
        capture_output=True,
        text=True
    )
    try:
        raw_output = result.stdout.strip()
        if result.returncode != 0 or not raw_output:
            log(f"⚠️ D1 Query returned error/empty: {result.stderr[:200]}")
            time.sleep(10)
            continue

        json_start = raw_output.find('[') if '[' in raw_output else raw_output.find('{')
        parsed_json = json.loads(raw_output[json_start:]) if json_start != -1 else []
        pending_files = parsed_json[0].get("results", []) if isinstance(parsed_json, list) else parsed_json.get("results", [])
    except Exception as e:
        log(f"⚠️ Failed to parse D1 response: {e}")
        time.sleep(10)
        continue

    if not pending_files:
        log("✨ Queue is empty. Sleeping for 30 seconds...")
        time.sleep(30)
        continue

    log(f"📦 Found {len(pending_files)} video(s) in queue.")

    for idx, file_record in enumerate(pending_files):
        if (time.time() - ENGINE_START_TIME) >= MAX_RUNTIME_SEC:
            exit(0)

        name = file_record["name"]
        target_url = file_record["target_url"]
        file_size = file_record["size"]
        raw_hash = str(file_record.get("hash", ""))
        provider_file_id = file_record.get("provider_file_id") or ""

        log(f"\n[{idx + 1}/{len(pending_files)}] 🎬 Processing: {name}")

        if "urn:btih:" not in raw_hash or "||" not in raw_hash:
            update_db_status(raw_hash, "FAILED_MALFORMED_HASH")
            continue

        # Deterministic, opaque ID (Unicode-safe, hides filename & infohash)
        hash_len = 16 if ACTIVE_STORAGE == "b2" else 24
        asset_id = hashlib.sha256(raw_hash.encode("utf-8")).hexdigest()[:hash_len]
        month_prefix = datetime.now(timezone.utc).strftime("%Y-%m")
        key_prefix = month_prefix if ACTIVE_STORAGE == "b2" else f"thumbnails/{month_prefix}"

        poster_key = f"{key_prefix}/{asset_id}_p.webp"
        preview_key = f"{key_prefix}/{asset_id}_v.mp4"

        poster_file, preview_file = "thumbnail.webp", "preview.mp4"
        clip_files = []

        try:
            # 1. Resolve Direct URL (passes fileId so TorBox hits the fast path)
            api_url = (
                f"{API_BASE_URL}?url={urllib.parse.quote(target_url)}"
                f"&action=play-direct&size={file_size}&fileName={urllib.parse.quote(name)}"
            )
            if provider_file_id:
                api_url += f"&fileId={urllib.parse.quote(str(provider_file_id))}"

            req = urllib.request.Request(api_url, headers=headers)
            with urllib.request.urlopen(req, timeout=30) as response:
                direct_url = json.loads(response.read().decode()).get("url")

            if not direct_url:
                raise Exception("API response missing 'url' key.")

            # 2. Advanced Metadata Extraction
            ffprobe_cmd = [
                "ffprobe", "-v", "error",
                *FFMPEG_NET_FLAGS,
                "-show_entries", "stream=codec_type,width,height,codec_name,color_transfer,channels:format=duration",
                "-of", "json", direct_url
            ]
            probe_result = subprocess.run(ffprobe_cmd, capture_output=True, text=True, timeout=30)
            probe_data = json.loads(probe_result.stdout) if probe_result.stdout else {}

            duration = float(probe_data.get('format', {}).get('duration', 0) or 0)
            v_stream = next((s for s in probe_data.get('streams', []) if s.get('codec_type') == 'video'), {})
            a_stream = next((s for s in probe_data.get('streams', []) if s.get('codec_type') == 'audio'), {})

            width = v_stream.get('width', 0)
            height = v_stream.get('height', 0)
            codec = v_stream.get('codec_name', 'unknown').upper()
            color = v_stream.get('color_transfer', '')
            audio_channels = a_stream.get('channels', 2)

            if (duration <= 0 and codec == 'UNKNOWN') or width == 0:
                log("   ⚠️ Stream unreadable or still downloading on CDN. Marking for retry...")
                update_db_status(raw_hash, "FAILED_UNREADABLE_OR_DOWNLOADING")
                continue

            if width >= 7600 or height >= 4320:
                resolution = "8K"
            elif width >= 3800 or height >= 2160:
                resolution = "4K"
            elif width >= 1900 or height >= 1080:
                resolution = "1080p"
            elif width >= 1200 or height >= 720:
                resolution = "720p"
            else:
                resolution = "480p"

            is_hdr = 1 if color in ['smpte2084', 'arib-std-b67'] else 0
            hdr_badge = " HDR" if is_hdr else ""
            audio_badge = f" | Audio: {audio_channels}ch" if audio_channels else ""

            log(f"   📊 Found: {resolution}{hdr_badge} | {codec}{audio_badge} | {int(duration)}s")

            time.sleep(1)

            # 3. Short Videos (<120s) -> WebP Poster Only
            if duration < 120:
                log("   ⏩ Short video. Generating HQ WebP poster only...")
                seek_time = "00:00:00" if duration <= 1 else "00:00:01"
                subprocess.run([
                    "ffmpeg", "-y", "-v", "error",
                    *FFMPEG_NET_FLAGS,
                    "-ss", seek_time,
                    "-i", direct_url, "-frames:v", "1",
                    "-c:v", "libwebp", "-quality", "78", "-compression_level", "6",
                    "-vf", "scale=1280:-2:flags=lanczos", poster_file
                ], timeout=TIMEOUT_SEC, check=True)

                cdn_poster = storage_engine.upload(f"./{poster_file}", poster_key, "image/webp")
                update_db_status(raw_hash, "SKIPPED_SHORT", cdn_poster, duration, resolution, codec, audio_channels, is_hdr)
                completed_updates.append({"hash": raw_hash, "targetUrl": target_url, "posterUrl": cdn_poster})
                continue

            # 4. Long Videos -> WebP Poster & MP4 Preview
            t1, t2, t3, t4, t5 = [round(duration * p, 2) for p in [0.10, 0.30, 0.50, 0.70, 0.90]]
            log("   ⚙️ Generating HQ V2 assets...")

            FFMPEG_HTTP_SEEK = [
                *FFMPEG_NET_FLAGS,
                "-seekable", "1",
                "-analyzeduration", "10000000",
                "-probesize", "10000000"
            ]

            log("   📥 Extracting animation frames with CDN Retry Logic...")
            animation_failed = False
            MAX_RETRIES = 3

            for i, t in enumerate([t1, t2, t3, t4, t5]):
                clip_name = f"temp_clip_{i}.mp4"
                success = False

                for attempt in range(MAX_RETRIES):
                    try:
                        subprocess.run([
                            "ffmpeg", "-y", "-v", "error",
                            *FFMPEG_HTTP_SEEK,
                            "-ss", str(t), "-t", "1", "-i", direct_url,
                            "-vf", "scale=640:-2:flags=lanczos,fps=10",
                            "-c:v", "libx264", "-preset", "veryfast", "-crf", "16", "-an",
                            clip_name
                        ], timeout=90, check=True)

                        success = True
                        clip_files.append(clip_name)
                        break

                    except subprocess.CalledProcessError:
                        log(f"   ⚠️ CDN limit hit on frame {i+1}/5. Retrying in 5s... (Attempt {attempt+1}/{MAX_RETRIES})")
                        time.sleep(5)

                if not success:
                    log(f"   ❌ Completely failed to extract frame {i+1} after {MAX_RETRIES} attempts.")
                    animation_failed = True
                    break

                time.sleep(3.5)

            log("   📸 Extracting 1280px HQ WebP Poster from raw source...")
            try:
                subprocess.run([
                    "ffmpeg", "-y", "-v", "error",
                    *FFMPEG_HTTP_SEEK,
                    "-ss", str(t1), "-i", direct_url, "-frames:v", "1",
                    "-c:v", "libwebp", "-quality", "78", "-compression_level", "6",
                    "-vf", "scale=1280:-2:flags=lanczos", poster_file
                ], timeout=TIMEOUT_SEC, check=True)
            except Exception as poster_err:
                log(f"   ⚠️ Raw poster extraction failed: {poster_err}")
                if len(clip_files) > 0 and os.path.exists(clip_files[0]):
                    subprocess.run([
                        "ffmpeg", "-y", "-v", "error",
                        "-i", clip_files[0], "-frames:v", "1",
                        "-c:v", "libwebp", "-quality", "78", "-compression_level", "6",
                        "-vf", "scale=1280:-2:flags=lanczos", poster_file
                    ], check=True)
                else:
                    raise poster_err

            cdn_poster = storage_engine.upload(f"./{poster_file}", poster_key, "image/webp")

            if not animation_failed and len(clip_files) == 5:
                log("   🧬 Stitching local files into Compact HQ MP4 Preview...")
                subprocess.run([
                    "ffmpeg", "-y", "-v", "fatal", "-err_detect", "ignore_err",
                    "-i", clip_files[0], "-i", clip_files[1], "-i", clip_files[2], "-i", clip_files[3], "-i", clip_files[4],
                    "-filter_complex", "[0:v][1:v][2:v][3:v][4:v]concat=n=5:v=1:a=0[v]",
                    "-map", "[v]", "-c:v", "libx264", "-preset", "veryslow", "-crf", "28",
                    "-profile:v", "main", "-pix_fmt", "yuv420p", "-movflags", "+faststart", "-an", preview_file
                ], timeout=TIMEOUT_SEC, check=True)

                log(f"   ☁️ Uploading V2 Previews to {ACTIVE_STORAGE.upper()}...")
                cdn_preview = storage_engine.upload(f"./{preview_file}", preview_key, "video/mp4")
                update_db_status(raw_hash, cdn_preview, cdn_poster, duration, resolution, codec, audio_channels, is_hdr)
                completed_updates.append({"hash": raw_hash, "targetUrl": target_url, "posterUrl": cdn_poster})
            else:
                log("   🛡️ Saved static poster fallback due to CDN seek limit.")
                update_db_status(raw_hash, "POSTER_ONLY", cdn_poster, duration, resolution, codec, audio_channels, is_hdr)
                completed_updates.append({"hash": raw_hash, "targetUrl": target_url, "posterUrl": cdn_poster})

            log("   ✅ Upload & DB Update Complete!")

        except urllib.error.HTTPError as e:
            error_body = e.read().decode('utf-8', errors='ignore')
            log(f"   ❌ HTTP ERROR {e.code}: {e.reason} | Body: {error_body[:200]}")
            update_db_status(raw_hash, f"FAILED_HTTP_{e.code}")
        except Exception as e:
            log(f"   ❌ ERROR: {e}")
            update_db_status(raw_hash, "FAILED")
        finally:
            for temp_file in [poster_file, preview_file, *clip_files]:
                if os.path.exists(temp_file):
                    os.remove(temp_file)

    if completed_updates:
        log(f"   🔔 Pinging Bulk Webhook to route {len(completed_updates)} new posters...")
        try:
            webhook_url = f"{API_BASE_URL}drive/webhook/finalize"
            webhook_headers = {**headers, "Content-Type": "application/json"}
            payload = json.dumps({"updates": completed_updates}).encode('utf-8')
            req = urllib.request.Request(webhook_url, data=payload, headers=webhook_headers, method='POST')
            with urllib.request.urlopen(req, timeout=15) as response:
                log(f"   ✅ Webhook success: {response.read().decode()}")
        except Exception as e:
            log(f"   ⚠️ Webhook failed (non-fatal): {e}")

    time.sleep(2)
