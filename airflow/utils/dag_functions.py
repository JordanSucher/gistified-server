import os
import psycopg2
import logging
import requests
import feedparser
from pydub import AudioSegment
import re
import openai
import time
import json
import hashlib

# Database connection settings
DB_CONN = {
    "dbname": "app_db",
    "user": "app_user",
    "password": os.getenv("APP_DB_PASSWORD"),
    "host": "postgres",
    "port": "5432",
}

# Paths for storing files
AUDIO_DIR = "/opt/airflow/data/audio"
TRANSCRIPT_DIR = "/opt/airflow/data/transcripts"
SUMMARY_DIR = "/opt/airflow/data/summaries"

# Groq: OpenAI-compatible API with a free tier. Models can be overridden in .env.
GROQ_BASE_URL = "https://api.groq.com/openai/v1"
TRANSCRIBE_MODEL = os.getenv("GROQ_TRANSCRIBE_MODEL", "whisper-large-v3-turbo")
# Tried in order: when one model hits its daily limit, the next one is used.
SUMMARY_MODELS = [
    m.strip()
    for m in os.getenv("GROQ_SUMMARY_MODELS", "openai/gpt-oss-120b,openai/gpt-oss-20b").split(",")
    if m.strip()
]
# The free tier caps tokens per minute, so long transcripts are summarized in parts.
SUMMARY_PART_CHARS = int(os.getenv("SUMMARY_PART_CHARS", "16000"))
# Waits longer than this (a daily limit, not a per-minute one) fail the task instead.
MAX_RATE_LIMIT_WAIT_SECONDS = 120
RATE_LIMIT_ATTEMPTS = 6
# Files left behind by failed runs are deleted after this long.
LEFTOVER_FILE_MAX_AGE_HOURS = 24
# Each run looks at the newest few episodes of every subscribed podcast. Any of them
# still without a summary is processed again, however old, until it has failed this
# many times (failures are counted in the Airflow Variable below).
EPISODES_PER_FEED = 3
MAX_EPISODE_ATTEMPTS = int(os.getenv("MAX_EPISODE_ATTEMPTS", "3"))
FAILED_ATTEMPTS_VARIABLE = "episode_failed_attempts"


def _failed_attempts():
    from airflow.models import Variable
    try:
        return Variable.get(FAILED_ATTEMPTS_VARIABLE, default_var={}, deserialize_json=True) or {}
    except Exception as e:
        logging.warning(f"Could not read {FAILED_ATTEMPTS_VARIABLE}: {e}")
        return {}


def _record_failed_attempts(urls):
    from airflow.models import Variable
    counts = _failed_attempts()
    for url in urls:
        counts[url] = counts.get(url, 0) + 1
    Variable.set(FAILED_ATTEMPTS_VARIABLE, counts, serialize_json=True)
    return counts

# Identify ourselves to podcast hosts the way podcast apps do. Some hosts refuse
# the generic "python-requests" client name.
HTTP_HEADERS = {
    "User-Agent": "Hearsay/1.0 (+" + os.getenv("GISTIFIED_SITE_URL", "https://podcasts.jordansucher.com") + ")"
}

SUMMARY_SYSTEM_PROMPT = """
    You are an insightful and succinct podcast summarizer.
    Summarize in 500 words or less, following the pareto principle.
    Correct misspellings, especially names.
    Ignore advertisements.

    Format as JSON with:
    {
        "takeaways": [5-10 key points],
        "quotes": [3 interesting quotes with attribution],
        "summary": [2-3 paragraphs]
    }

    Every list item must be a plain string, never an object. Write each quote as
    "\u201cquote text\u201d \u2013 Speaker Name".

    Respond with only the JSON object.
"""

PART_NOTES_SYSTEM_PROMPT = """
    You are taking notes on one part of a podcast transcript.
    List the key points and notable facts, plus 1-2 memorable quotes with the
    speaker's name if it is known. Correct misspellings, especially names.
    Ignore advertisements. Use plain bullet points, under 300 words.
"""


def get_llm_client():
    """Groq client; rate-limit retries are handled by call_with_rate_limit_retry."""
    return openai.OpenAI(
        api_key=os.getenv("GROQ_API_KEY"),
        base_url=GROQ_BASE_URL,
        max_retries=2,
        timeout=300,
    )


def _retry_after_seconds(error):
    response = getattr(error, "response", None)
    headers = getattr(response, "headers", None) or {}
    try:
        return float(headers.get("retry-after"))
    except (TypeError, ValueError):
        return None


def call_with_rate_limit_retry(make_request):
    """Run make_request, waiting out short (per-minute) rate limits."""
    for attempt in range(1, RATE_LIMIT_ATTEMPTS + 1):
        try:
            return make_request()
        except openai.RateLimitError as e:
            wait = _retry_after_seconds(e)
            if wait is None:
                wait = min(60, 5 * 2 ** attempt)
            if wait > MAX_RATE_LIMIT_WAIT_SECONDS or attempt == RATE_LIMIT_ATTEMPTS:
                raise
            logging.warning(f"Rate limited; waiting {wait:.0f}s (attempt {attempt}/{RATE_LIMIT_ATTEMPTS})")
            time.sleep(wait)


def _chat(client, system_prompt, user_content, max_output_tokens):
    """Chat completion across SUMMARY_MODELS, moving on when one is out of quota."""
    last_error = None
    for model in SUMMARY_MODELS:
        extra = {"reasoning_effort": "low"} if "gpt-oss" in model else {}
        try:
            response = call_with_rate_limit_retry(
                lambda: client.chat.completions.create(
                    model=model,
                    messages=[
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_content},
                    ],
                    max_completion_tokens=max_output_tokens,
                    extra_body=extra or None,
                )
            )
            return response.choices[0].message.content
        except openai.RateLimitError as e:
            logging.warning(f"{model} is out of quota, trying the next model: {e}")
            last_error = e
    raise last_error


def _split_text(text, max_chars):
    parts = []
    while len(text) > max_chars:
        cut = text.rfind(" ", 0, max_chars)
        if cut <= 0:
            cut = max_chars
        parts.append(text[:cut])
        text = text[cut:].lstrip()
    if text:
        parts.append(text)
    return parts


def _strip_code_fence(text):
    if not isinstance(text, str):
        return text
    stripped = text.strip()
    if stripped.startswith("```"):
        stripped = stripped.split("\n", 1)[1] if "\n" in stripped else ""
        if stripped.rstrip().endswith("```"):
            stripped = stripped.rstrip()[:-3]
    return stripped.strip()



def _file_stem(url):
    """Unique file name for an episode. Many feeds end every URL with the same
    name (e.g. .../audio.mp3), so add a short hash of the full URL."""
    base = re.sub(r'[^\w\-_]', '_', os.path.basename(url))[:80]
    return f"{base}_{hashlib.sha1(url.encode()).hexdigest()[:10]}"

def _item_to_text(item):
    if item is None:
        return ""
    if isinstance(item, str):
        return item.strip()
    if isinstance(item, (int, float, bool)):
        return str(item)
    if isinstance(item, list):
        return " ".join(t for t in (_item_to_text(i) for i in item) if t)
    if isinstance(item, dict):
        text = next((item[k] for k in ("quote", "text", "content", "point", "takeaway") if item.get(k)), None)
        who = next((item[k] for k in ("attribution", "speaker", "author", "source") if item.get(k)), None)
        if text is not None:
            body = _item_to_text(text).strip('"\u201c\u201d')
            return f"\u201c{body}\u201d \u2013 {_item_to_text(who)}" if who else _item_to_text(text)
        return " \u2013 ".join(t for t in (_item_to_text(v) for v in item.values()) if t)
    return str(item)


def _to_list(value, split_paragraphs=False):
    if value is None:
        return []
    if isinstance(value, str):
        if split_paragraphs:
            return [p.strip() for p in re.split(r"\n\s*\n", value) if p.strip()]
        return [value.strip()] if value.strip() else []
    if isinstance(value, list):
        return [t for t in (_item_to_text(v) for v in value) if t]
    text = _item_to_text(value)
    return [text] if text else []


def normalize_summary_json(text):
    """Return the summary as JSON in the website's format (lists of strings).
    Raises ValueError if the model's reply isn't a JSON object."""
    try:
        data = json.loads(_strip_code_fence(text))
    except (TypeError, ValueError) as e:
        raise ValueError(f"Summary is not valid JSON: {e}")
    if not isinstance(data, dict):
        raise ValueError("Summary JSON is not an object")
    normalized = {
        "takeaways": _to_list(data.get("takeaways")),
        "quotes": _to_list(data.get("quotes")),
        "summary": _to_list(data.get("summary"), split_paragraphs=True),
    }
    if not normalized["takeaways"] or not normalized["summary"]:
        raise ValueError("Summary JSON is missing takeaways or summary")
    return json.dumps(normalized, ensure_ascii=False, indent=2)


def summarize_transcript(client, transcript):
    """Summarize a transcript, in parts when it is too long for one request."""
    if len(transcript) <= SUMMARY_PART_CHARS:
        return normalize_summary_json(_chat(client, SUMMARY_SYSTEM_PROMPT, transcript, 2000))

    parts = _split_text(transcript, SUMMARY_PART_CHARS)
    notes = []
    for i, part in enumerate(parts, 1):
        logging.info(f"Taking notes on part {i}/{len(parts)}")
        notes.append(_chat(client, PART_NOTES_SYSTEM_PROMPT, part, 700))

    combined = "\n\n".join(f"Part {i}:\n{n}" for i, n in enumerate(notes, 1))
    return normalize_summary_json(_chat(
        client,
        SUMMARY_SYSTEM_PROMPT,
        "These are notes taken on each part of one podcast episode, in order:\n\n" + combined,
        2000,
    ))


def remove_leftover_files(max_age_hours=LEFTOVER_FILE_MAX_AGE_HOURS):
    """Delete pipeline files older than max_age_hours (left behind by failed runs)."""
    cutoff = time.time() - max_age_hours * 3600
    removed, freed = 0, 0
    for directory in (AUDIO_DIR, TRANSCRIPT_DIR, SUMMARY_DIR):
        if not os.path.isdir(directory):
            continue
        for name in os.listdir(directory):
            path = os.path.join(directory, name)
            try:
                if os.path.isfile(path) and os.path.getmtime(path) < cutoff:
                    size = os.path.getsize(path)
                    os.remove(path)
                    removed += 1
                    freed += size
            except FileNotFoundError:
                pass
    logging.info(f"Removed {removed} leftover files ({freed / 1e9:.2f} GB)")
    return {"removed": removed, "bytes_freed": freed}


def fetch_podcasts_from_db():
    """Fetch all podcast RSS feeds"""
    with psycopg2.connect(**DB_CONN) as conn:
        with conn.cursor() as cur:
            # Only podcasts someone is subscribed to
            cur.execute("""
                SELECT p.id, p.title, p."rssFeedUrl" FROM "Publication" p
                WHERE EXISTS (SELECT 1 FROM "Subscription" s WHERE s."publicationId" = p.id)
            """)
            publications = [
                {"id": row[0], "title": row[1], "rssFeedUrl": row[2]} 
                for row in cur.fetchall()
            ]
    
    if not publications:
        raise ValueError("No podcasts found in database")
    return publications


# Publisher transcripts (the Podcasting 2.0 <podcast:transcript> tag). When a feed
# links one, we use it instead of downloading and transcribing the audio.
PODCAST_NS = "{https://podcastindex.org/namespace/1.0}"
# Preferred formats first: plain text and JSON keep speaker names cleanly.
TRANSCRIPT_TYPE_RANK = ["text/plain", "application/json", "text/vtt",
                        "application/x-subrip", "application/srt", "text/srt", "text/html"]
MIN_TRANSCRIPT_CHARS = 1000


def _feed_transcripts(xml_bytes):
    """Map each item's enclosure URL to its best transcript {"url", "type"}."""
    import xml.etree.ElementTree as ET
    found = {}
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as e:
        logging.warning(f"Couldn't read transcript tags from feed: {e}")
        return found
    for item in root.iter("item"):
        enclosure = item.find("enclosure")
        if enclosure is None or not enclosure.get("url"):
            continue
        options = [(t.get("type", "").lower().split(";")[0].strip(), t.get("url"))
                   for t in item.findall(f"{PODCAST_NS}transcript") if t.get("url")]
        options = [o for o in options if o[0] in TRANSCRIPT_TYPE_RANK]
        if options:
            kind, url = min(options, key=lambda o: TRANSCRIPT_TYPE_RANK.index(o[0]))
            found[enclosure.get("url")] = {"url": url, "type": kind}
    return found


def _transcript_to_text(body, kind):
    """Turn a transcript file (plain, JSON, VTT, SRT or HTML) into plain text,
    with speaker names where the file has them."""
    import html as html_lib
    if kind == "application/json":
        data = json.loads(body)
        lines, last_speaker = [], None
        for seg in data.get("segments", []):
            text = (seg.get("body") or "").strip()
            if not text:
                continue
            speaker = seg.get("speaker")
            if speaker and speaker != last_speaker:
                lines.append(f"\n{speaker}: {text}")
                last_speaker = speaker
            else:
                lines.append(text)
        return re.sub(r"[ \t]+", " ", " ".join(lines)).strip()
    if kind in ("text/vtt", "application/x-subrip", "application/srt", "text/srt"):
        out, last_speaker = [], None
        for line in body.splitlines():
            line = line.strip()
            if (not line or line.isdigit() or "-->" in line or line.startswith("WEBVTT")
                    or line.startswith("NOTE") or line.startswith("STYLE")):
                continue
            m = re.match(r"<v(?:\.[^ >]*)?\s+([^>]+)>(.*)", line)
            if m:
                speaker, line = m.group(1).strip(), m.group(2)
                if speaker != last_speaker:
                    line = f"\n{speaker}: {line}"
                    last_speaker = speaker
            out.append(re.sub(r"<[^>]+>", "", line))
        return html_lib.unescape(re.sub(r"[ \t]+", " ", " ".join(out))).strip()
    if kind == "text/html":
        text = re.sub(r"(?is)<(script|style).*?</\1>", " ", body)
        text = re.sub(r"(?i)<br\s*/?>|</p>", "\n", text)
        text = re.sub(r"<[^>]+>", " ", text)
        return html_lib.unescape(re.sub(r"[ \t]+", " ", text)).strip()
    # Plain text: drop lines that are only a timestamp, like "00:00:15"
    lines = [l for l in body.splitlines()
             if not re.fullmatch(r"\s*\[?\d{1,2}:\d{2}(:\d{2})?([.,]\d+)?\]?\s*", l)]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


def _fetch_publisher_transcript(episode):
    """Download and convert the feed's transcript. Returns the text, or None if
    there isn't a usable one (the caller then transcribes the audio)."""
    url, kind = episode.get("transcript_url"), episode.get("transcript_type")
    if not url:
        return None
    try:
        response = requests.get(url, headers=HTTP_HEADERS, timeout=60)
        response.raise_for_status()
        response.encoding = response.encoding or "utf-8"
        text = _transcript_to_text(response.text, kind)
    except Exception as e:
        logging.warning(f"Publisher transcript unusable ({url}): {e}; transcribing the audio instead")
        return None
    if len(text) < MIN_TRANSCRIPT_CHARS:
        logging.warning(f"Publisher transcript too short ({len(text)} chars, {url}); transcribing the audio instead")
        return None
    return text


def _refresh_artwork(podcast, feed):
    """Shows replace their artwork, and the old image link stops working. Keep the
    stored link in step with the feed. Never fails the feed step."""
    image = (feed.feed.get("image") or {}).get("href")
    if not image or not image.startswith("http"):
        return
    try:
        with psycopg2.connect(**DB_CONN) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    'UPDATE "Publication" SET imageurl = %s WHERE id = %s AND imageurl IS DISTINCT FROM %s',
                    (image, podcast["id"], image),
                )
                if cur.rowcount:
                    logging.info(f"Updated artwork for {podcast['title']}: {image}")
    except Exception as e:
        logging.warning(f"Couldn't update artwork for {podcast['title']}: {e}")


def get_podcast_episodes_from_feed(podcast):
    """Fetch recent episodes for a single podcast"""
    try: 
        response = requests.get(podcast["rssFeedUrl"], headers=HTTP_HEADERS, timeout=60)
        response.raise_for_status()
        feed = feedparser.parse(response.text)
        transcripts = _feed_transcripts(response.content)
        _refresh_artwork(podcast, feed)

        if not feed.entries:
            logging.warning(f"No episodes found for {podcast['title']}")
            return []
            
        return [
            {
                "publication_id": podcast["id"],
                "episode_title": entry.title,
                "episode_summary": entry.summary,
                "episode_pub_date": entry.published,
                "episode_url": entry.enclosures[0].href if entry.enclosures else None,
                "transcript_url": transcripts.get(entry.enclosures[0].href, {}).get("url"),
                "transcript_type": transcripts.get(entry.enclosures[0].href, {}).get("type"),
            }
            for entry in feed.entries[:EPISODES_PER_FEED] if entry.enclosures
        ]
    
    except requests.RequestException as e:
        logging.error(f"Error fetching podcast feed {podcast['rssFeedUrl']}: {str(e)}")
        raise
    except Exception as e:
        logging.error(f"Error parsing podcast feed: {str(e)}")
        raise


def flatten_episodes_from_nested_list(nested_episodes):
    """Flatten list of episode lists into single list of episodes"""
    flattened = []
    for episode_list in nested_episodes:
        flattened.extend(episode_list)

    if not flattened:
        logging.warning("No episodes found")
    return flattened

def insert_episode_to_db(episode):
    """Insert single episode and return info if new"""

    if not episode.get("episode_url"):
        logging.warning(f"Skipping episode with no URL: {episode.get('episode_title', 'Unknown')}")
        return {"id": None, "url": "", "status": "skipped"}

    logging.info(f"Inserting episode: {episode}")

    try: 
        with psycopg2.connect(**DB_CONN) as conn:
            with conn.cursor() as cur:
                # Feeds sometimes change an episode's audio link (a new tracking
                # prefix, say). If this URL is new but the podcast already has an
                # episode with the same title and date, move that episode to the new
                # URL instead of storing (and summarizing) the episode a second time.
                cur.execute('SELECT 1 FROM "Episode" WHERE url = %s', (episode["episode_url"],))
                if not cur.fetchone():
                    cur.execute(
                        """
                        SELECT e.id FROM "Episode" e
                        WHERE e."publicationId" = %s AND e.title = %s AND e."publishedAt" = %s
                        ORDER BY EXISTS (SELECT 1 FROM "Summary" s WHERE s."episodeId" = e.id) DESC, e.id
                        LIMIT 1
                        """,
                        (episode["publication_id"], episode["episode_title"], episode["episode_pub_date"]),
                    )
                    same = cur.fetchone()
                    if same:
                        logging.info(f"Episode {same[0]} has a new URL; updating it to {episode['episode_url']}")
                        cur.execute('UPDATE "Episode" SET url = %s WHERE id = %s', (episode["episode_url"], same[0]))
                        conn.commit()

                cur.execute(
                    """
                    INSERT INTO \"Episode\" (title, description, url, \"publicationId\", \"publishedAt\")
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (url) DO NOTHING
                    RETURNING id, url
                    """,
                    (
                        episode["episode_title"],
                        episode["episode_summary"],
                        episode["episode_url"],
                        episode["publication_id"],
                        episode["episode_pub_date"]
                    )
                )
                result = cur.fetchone()
                conn.commit()
                
                transcript = {"transcript_url": episode.get("transcript_url"),
                              "transcript_type": episode.get("transcript_type")}
                if result:
                    return {"id": result[0], "url": result[1], "status": "new", **transcript}
                
                # Existing episode: process it again if an earlier run failed before
                # its summary was stored, unless it has already failed too often.
                cur.execute(
                    """
                    SELECT e.id,
                           NOT EXISTS (SELECT 1 FROM "Summary" s WHERE s."episodeId" = e.id)
                    FROM "Episode" e WHERE e.url = %s
                    """,
                    (episode["episode_url"],)
                )
                existing = cur.fetchone()

                if existing and existing[1]:
                    attempts = _failed_attempts().get(episode["episode_url"], 0)
                    if attempts >= MAX_EPISODE_ATTEMPTS:
                        logging.warning(f"Giving up on {episode['episode_url']} after {attempts} failed attempts")
                        return {"id": existing[0], "url": episode["episode_url"], "status": "exists"}
                    logging.info(f"Retrying episode without a summary: {episode['episode_url']}")
                    return {"id": existing[0], "url": episode["episode_url"], "status": "new", **transcript}

                return {
                    "id": existing[0] if existing else None,
                    "url": episode["episode_url"],
                    "status": "exists"
                }
        
    except Exception as e:
        logging.error(f"Error inserting episode: {str(e)}")
        raise

def process_audio_for_episode(episode):
    """Download and split audio for single episode"""
    if not episode or episode.get("status") != "new":
        logging.info(f"Skipping audio processing for existing episode: {episode.get('url') if episode else None}")
        return {
            "episode_url": episode.get("url") if episode else None,
            "main_audio_path": None,
            "chunk_paths": [],
            "status": "skipped"
        }

    if not episode.get("url"):
        raise ValueError(f"Invalid episode data received: {episode}")

    text = _fetch_publisher_transcript(episode)
    if text:
        transcript_path = os.path.join(TRANSCRIPT_DIR, f"{_file_stem(episode['url'])}.txt")
        with open(transcript_path, "w") as f:
            f.write(text)
        logging.info(f"Using the publisher's transcript ({len(text)} chars) for {episode['url']}")
        return {
            "episode_url": episode["url"],
            "main_audio_path": None,
            "chunk_paths": [],
            "transcript_path": transcript_path,
            "status": "publisher_transcript",
        }


    try:
        episode_url = episode["url"]
        safe_filename = _file_stem(episode_url)
        local_path = os.path.join(AUDIO_DIR, safe_filename)

        # Download
        response = requests.get(episode_url, stream=True, headers=HTTP_HEADERS, timeout=120)
        response.raise_for_status()
        with open(local_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)

        # Split into chunks
        try:
            audio = AudioSegment.from_file(local_path)
        except Exception as e:
            os.remove(local_path)
            raise ValueError(f"Error processing audio: {e}")
        
        chunk_size_ms = 15 * 60 * 1000
        chunks = []

        for i, start in enumerate(range(0, len(audio), chunk_size_ms)):
            chunk = audio[start:start + chunk_size_ms]
            chunk_path = f"{local_path}_chunk_{i}.mp3"
            # 64 kbps keeps a 15-minute chunk near 7 MB, under Groq's 25 MB upload limit
            chunk.export(chunk_path, format="mp3", bitrate="64k")
            chunks.append(chunk_path)

        return {
            "episode_url": episode_url,
            "main_audio_path": local_path,
            "chunk_paths": chunks
        }

    except requests.RequestException as e:
        logging.error(f"Failed to download audio: {str(e)}")
        raise ValueError(f"Failed to download audio: {str(e)}")
    
    except Exception as e:
        logging.error(f"Failed to process audio: {str(e)}")
        # Clean up any partial files
        if 'local_path' in locals() and os.path.exists(local_path):
            os.remove(local_path)
        for chunk_path in chunks:
            if os.path.exists(chunk_path):
                os.remove(chunk_path)
        raise


def transcribe_audio_for_episode(audio_info):
        """Generate transcript for single episode"""
        if not audio_info or audio_info.get("status") == "skipped":
            logging.info(f"Skipping transcription for: {audio_info.get('episode_url') if audio_info else 'unknown'}")

            return {
                "episode_url": audio_info.get("episode_url") if audio_info else None,
                "transcript_path": None,
                "audio_paths": [],
                "status": "skipped",
                # Keep an earlier step's error, so the run counts it as a failure
                "error": audio_info.get("error") if audio_info else None,
            }

        if audio_info.get("status") == "publisher_transcript":
            logging.info(f"Publisher transcript already saved for: {audio_info['episode_url']}")
            return {
                "episode_url": audio_info["episode_url"],
                "transcript_path": audio_info["transcript_path"],
                "audio_paths": [],
                "status": "processed",
            }

        if not audio_info.get("chunk_paths"):
            raise ValueError(f"Invalid audio info received: {audio_info}")

        try: 
            logging.info(f"Transcribing audio for: {audio_info['episode_url']}")

            client = get_llm_client()
            transcripts = []

            for chunk_path in audio_info["chunk_paths"]:

                if not os.path.exists(chunk_path):
                    raise ValueError(f"Audio chunk not found: {chunk_path}")

                def transcribe_chunk(path=chunk_path):
                    with open(path, "rb") as audio_file:
                        return client.audio.transcriptions.create(
                            model=TRANSCRIBE_MODEL,
                            file=audio_file,
                        )

                response = call_with_rate_limit_retry(transcribe_chunk)
                transcripts.append(response.text)

            if not transcripts:
                raise ValueError(f"No transcripts generated for: {audio_info['episode_url']}")

            # Save combined transcript
            full_transcript = " ".join(transcripts)
            safe_filename = _file_stem(audio_info["episode_url"])
            transcript_path = os.path.join(TRANSCRIPT_DIR, f"{safe_filename}.txt")
            
            with open(transcript_path, "w") as f:
                f.write(full_transcript)

            return {
                "episode_url": audio_info["episode_url"],
                "transcript_path": transcript_path,
                "audio_paths": [audio_info["main_audio_path"]] + audio_info["chunk_paths"],
                "status": "processed"
            }
        
        except Exception as e:
            logging.error(f"Transcription failed: {str(e)}")
            # Clean up any partial files
            if 'transcript_path' in locals() and os.path.exists(transcript_path):
                os.remove(transcript_path)
            raise



def generate_summary_for_episode(transcript_info):
        """Generate summary for single episode"""
        if not transcript_info or transcript_info.get("status") == "skipped":
            logging.info(f"Skipping summary for: {transcript_info.get('episode_url') if transcript_info else 'unknown'}")
            return {
                "episode_url": transcript_info.get("episode_url") if transcript_info else None,
                "summary_path": None,
                "audio_paths": [],
                "transcript_path": None,
                "status": "skipped",
                "error": transcript_info.get("error") if transcript_info else None,
            }

        if not transcript_info.get("transcript_path") or not os.path.exists(transcript_info["transcript_path"]):
            raise ValueError(f"Invalid or missing transcript: {transcript_info}")

        try: 
            logging.info(f"Generating summary for: {transcript_info['episode_url']}")
            client = get_llm_client()
            
            with open(transcript_info["transcript_path"], "r") as f:
                transcript = f.read()

                if not transcript.strip():
                    raise ValueError("Empty transcript")


                summary = summarize_transcript(client, transcript)
                safe_filename = _file_stem(transcript_info["episode_url"])
                summary_path = os.path.join(SUMMARY_DIR, f"{safe_filename}.json")

                with open(summary_path, "w") as f:
                    f.write(summary)

                return {
                    "episode_url": transcript_info["episode_url"],
                    "summary_path": summary_path,
                    "audio_paths": transcript_info["audio_paths"],
                    "transcript_path": transcript_info["transcript_path"],
                    "status": "processed"
                }
        
        except Exception as e:
            logging.error(f"Summary generation failed: {str(e)}")
            # Clean up any partial files
            if 'summary_path' in locals() and os.path.exists(summary_path):
                os.remove(summary_path)
            raise


def store_summary_for_episode(summary_info):
        """Store summary and clean up files"""
        if not summary_info or summary_info.get("status") == "skipped":
            logging.info(f"Skipping DB storage for: {summary_info.get('episode_url') if summary_info else 'unknown'}")
            return

        if not summary_info.get("summary_path") or not os.path.exists(summary_info["summary_path"]):
            raise ValueError(f"Invalid or missing summary: {summary_info}")

        try:             
            with psycopg2.connect(**DB_CONN) as conn:
                with conn.cursor() as cur:
                    with open(summary_info["summary_path"], "r") as f:
                        summary = f.read()

                        if not summary.strip():
                            raise ValueError("Empty summary")
                        
                        cur.execute(
                            "SELECT id FROM \"Episode\" WHERE url = %s", 
                            (summary_info["episode_url"],)
                        )

                        result = cur.fetchone()

                        if not result:
                            raise ValueError(f"Episode not found for URL: {summary_info['episode_url']}")

                        episode_id = result[0]

                        cur.execute(
                            """
                            INSERT INTO "Summary" (content, \"episodeId\", status) 
                            VALUES (%s, %s, %s)
                            """,
                            (summary, episode_id, "published")
                        )
                        conn.commit()

            # Clean up all files
            logging.info(f"Cleaning up files for: {summary_info['episode_url']}")

            for path in summary_info["audio_paths"]:
                if os.path.exists(path):
                    os.remove(path)
            
            for path in [summary_info["transcript_path"], summary_info["summary_path"]]:
                if os.path.exists(path):
                    os.remove(path)

        except Exception as e:
            logging.error(f"Failed to store summary: {str(e)}")
            raise



def run_step_or_skip(step_name, step, step_input):
    """Run one per-episode step. If it fails, log it, delete that episode's files and
    return a "skipped" result, so the other episodes in the run carry on. The
    episode still has no summary, so the next run tries it again."""
    try:
        return step(step_input)
    except Exception as e:
        info = step_input or {}
        url = info.get("episode_url") or info.get("url")
        logging.exception(f"{step_name} failed for {url}; it will be retried on the next run")
        paths = list(info.get("chunk_paths") or []) + list(info.get("audio_paths") or [])
        paths += [info.get("main_audio_path"), info.get("transcript_path"), info.get("summary_path")]
        for path in paths:
            if path and os.path.exists(path):
                os.remove(path)
        return {
            "episode_url": url,
            "main_audio_path": None,
            "chunk_paths": [],
            "audio_paths": [],
            "transcript_path": None,
            "summary_path": None,
            "status": "skipped",
            "error": f"{step_name}: {e}",
        }


def mark_episode_failed(url, error):
    """Record in the database that we gave up on an episode, so the site can say so
    instead of showing it as still summarizing. It is a summary row with status
    "processing" and content {"failed": true}; the site only shows "published" ones."""
    if not url:
        return
    with psycopg2.connect(**DB_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO "Summary" (content, "episodeId", status)
                SELECT %s, e.id, 'processing' FROM "Episode" e
                WHERE e.url = %s
                  AND NOT EXISTS (SELECT 1 FROM "Summary" s WHERE s."episodeId" = e.id)
                """,
                (json.dumps({"failed": True, "error": str(error)[:300]}), url),
            )
        conn.commit()


def report_episode_results(results):
    """Log what happened to each episode, and fail the run (after all the work is
    done) if any episode failed, so failures show up in the Airflow UI."""
    results = [r for r in results if r]
    stored = [r for r in results if r.get("status") == "stored"]
    failed = [r for r in results if r.get("error")]
    logging.info(f"Episodes: {len(stored)} summaries stored, {len(failed)} failed, "
                 f"{len(results) - len(stored) - len(failed)} skipped (already summarized)")
    for r in failed:
        logging.error(f"Failed: {r.get('episode_url')} -> {r['error']}")
    if failed:
        counts = _record_failed_attempts([r.get("episode_url") for r in failed if r.get("episode_url")])
        given_up = []
        for r in failed:
            n = counts.get(r.get("episode_url"), 0)
            if n >= MAX_EPISODE_ATTEMPTS:
                logging.error(f"{r.get('episode_url')} has failed {n} times and won't be retried")
                mark_episode_failed(r.get("episode_url"), r["error"])
                given_up.append(r.get("episode_url"))
        if given_up:
            # Fails the run, which emails an alert (utils/alerts.py)
            raise RuntimeError(f"Gave up on {len(given_up)} episode(s) after {MAX_EPISODE_ATTEMPTS} failed attempts: {', '.join(given_up)}")
        logging.warning(f"{len(failed)} episode(s) failed; they will be retried on the next run")
    return {"stored": len(stored), "failed": 0}
