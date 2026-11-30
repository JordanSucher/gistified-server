from airflow.decorators import dag, task
from datetime import datetime, timedelta
import logging
import os
from typing import TypedDict, List, Optional
from utils.alerts import notify_failure
from utils.dag_functions import fetch_podcasts_from_db, get_podcast_episodes_from_feed, flatten_episodes_from_nested_list, insert_episode_to_db, process_audio_for_episode, transcribe_audio_for_episode, generate_summary_for_episode, store_summary_for_episode, remove_leftover_files, run_step_or_skip, report_episode_results

# Type definitions for better type checking
class PodcastFeed(TypedDict):
    id: int
    title: str
    rssFeedUrl: str

class Episode(TypedDict):
    publication_id: int
    episode_title: str
    episode_summary: str
    episode_pub_date: str
    episode_url: str

class InsertedEpisode(TypedDict):
    id: Optional[int]
    url: str
    status: Optional[str]

class AudioProcessingResult(TypedDict):
    episode_url: Optional[str]
    main_audio_path: Optional[str]
    chunk_paths: List[str]
    status: str

class TranscriptionResult(TypedDict):
    episode_url: Optional[str]
    transcript_path: Optional[str]
    audio_paths: List[str]
    status: str

class SummaryResult(TypedDict):
    episode_url: Optional[str]
    summary_path: Optional[str]
    audio_paths: List[str]
    transcript_path: Optional[str]
    status: str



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

# Ensure directories exist
for directory in [AUDIO_DIR, TRANSCRIPT_DIR, SUMMARY_DIR]:
    os.makedirs(directory, exist_ok=True)

@dag(
    schedule_interval="0 * * * *",
    start_date=datetime(2025, 2, 22),
    catchup=False,
    tags=['podcast'],
    max_active_runs=1,
    max_active_tasks=3,
    on_failure_callback=notify_failure,
    default_args={
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
        'execution_timeout': timedelta(hours=2)
    }
)
def process_podcasts():
    """
    DAG for fetching and processing podcast episodes in parallel.
    """
    
    @task
    def cleanup_leftover_files() -> dict:
        """Delete files that failed runs left behind, so the disk can't fill up"""
        return remove_leftover_files()

    @task
    def fetch_podcasts() -> List[PodcastFeed]:
        """Fetch podcast feeds from the database"""
        return fetch_podcasts_from_db()

    @task
    def get_podcast_episodes(podcast: PodcastFeed) -> List[Episode]:
        """Fetch recent episodes for a single podcast"""
        return get_podcast_episodes_from_feed(podcast)
    
    @task
    def flatten_episodes(nested_episodes: List[List[Episode]]) -> List[Episode]:
        """Flatten list of episode lists into single list of episodes"""
        return flatten_episodes_from_nested_list(nested_episodes)

    @task
    def insert_episodes(episodes: List[Episode]) -> List[InsertedEpisode]:
        """Store any new episodes and return only the ones that need a summary.

        This is one task rather than one per episode: Airflow spends a few seconds
        starting each task, and most episodes in a run are already summarized.
        Only the episodes returned here go through the audio and summary steps."""
        to_process, failures, seen = [], 0, set()
        for episode in episodes:
            # Two podcast entries can share a feed (Hell Gate is in twice). Process
            # each audio link once, or the copies clean up each other's files.
            if episode.get("episode_url") in seen:
                continue
            seen.add(episode.get("episode_url"))
            try:
                result = insert_episode_to_db(episode)
            except Exception:
                failures += 1
                logging.exception(f"Couldn't store episode {episode.get('episode_url')}")
                continue
            if result and result.get("status") == "new":
                to_process.append(result)
        logging.info(f"{len(to_process)} of {len(episodes)} episodes need a summary")
        if episodes and failures == len(episodes):
            raise RuntimeError("Couldn't store any episodes; is the database reachable?")
        return to_process

    @task
    def process_audio(episode: InsertedEpisode) -> AudioProcessingResult:
        """Download and split audio for single episode"""
        return run_step_or_skip("process_audio", process_audio_for_episode, episode)

    @task
    def transcribe_audio(audio_info: AudioProcessingResult) -> TranscriptionResult:
        """Generate transcript for single episode"""
        return run_step_or_skip("transcribe_audio", transcribe_audio_for_episode, audio_info)

    @task
    def generate_summary(transcript_info: TranscriptionResult) -> SummaryResult:
        """Generate summary for single episode"""
        return run_step_or_skip("generate_summary", generate_summary_for_episode, transcript_info)

    @task
    def store_summary(summary_info: SummaryResult) -> dict:
        """Store summary and clean up files"""
        if not summary_info or summary_info.get("status") == "skipped":
            store_summary_for_episode(summary_info)  # logs the skip
            return summary_info
        result = run_step_or_skip("store_summary", store_summary_for_episode, summary_info)
        if result and result.get("error"):
            return result
        return {"episode_url": summary_info.get("episode_url"), "status": "stored"}

    @task
    def report_results(results: List[dict]) -> dict:
        """Summarize the run; fails (without blocking anything) if any episode failed"""
        return report_episode_results(results)

    # Define the task flow
    cleanup = cleanup_leftover_files()
    podcasts = fetch_podcasts()
    cleanup >> podcasts
    episodes = get_podcast_episodes.expand(podcast=podcasts)

    # Flatten the nested list of episodes
    flattened = flatten_episodes(episodes)
    # When nothing needs a summary, the steps below have no work and Airflow
    # marks them skipped; the run still succeeds.
    new_episodes = insert_episodes(flattened)

    # Process audio and generate summary
    audio_files = process_audio.expand(episode=new_episodes)
    transcripts = transcribe_audio.expand(audio_info=audio_files)
    summaries = generate_summary.expand(transcript_info=transcripts)
    stored = store_summary.expand(summary_info=summaries)
    report_results(stored)

# Create the DAG
dag = process_podcasts()
