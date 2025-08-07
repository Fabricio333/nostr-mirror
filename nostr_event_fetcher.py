"""
Nostr Relay Event Fetcher
==========================
Fetch events from authors you follow on Nostr, deduplicate them via cache,
and optionally publish them to your own relay.
"""

import time
import json
import logging
import argparse
import sys
import asyncio
import websockets
from typing import List, Dict
from dataclasses import dataclass
from pathlib import Path

# ----------------------------- Logging Setup -----------------------------

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('nostr_relay.log')
    ]
)
logger = logging.getLogger(__name__)


def log_phase(title: str):
    logger.info("=" * 60)
    logger.info(f"✦ {title.upper()}")
    logger.info("=" * 60)


def log_summary(total_contacts: int, total_fetched: int, published: int, dry_run: bool, start_time: float):
    elapsed = time.time() - start_time
    logger.info("=" * 60)
    logger.info("📊 FINAL SUMMARY")
    logger.info("=" * 60)
    logger.info(f"👥 Contacts processed: {total_contacts}")
    logger.info(f"📟 Events fetched: {total_fetched}")
    logger.info(f"{'📤 Would publish' if dry_run else '🚀 Events published'}: {published}")
    logger.info(f"⏱️ Runtime duration: {elapsed:.2f}s")
    logger.info("✅ Done.")


# ----------------------------- Configuration -----------------------------

@dataclass
class Config:
    npub: str
    relay: str
    source_relays: List[str]
    max_events_per_author: int = 75
    connection_timeout: int = 10
    batch_size: int = 10
    rate_limit_delay: float = 0.05
    max_retries: int = 3
    cache_file: str = "event_cache.json"


DEFAULT_CONFIG = Config(
    npub="npub1m9vsm9d8sy0pevcjhenwm4ny6l37dm2hsg4dnusna43ql3n5305qy4zlg4",
    relay="wss://relay.wearebitcoin.org",
    source_relays=[
        "wss://nos.lol",
        "wss://relay.damus.io",
        "wss://nostr.wine",
        "wss://relay.nostr.band",
        "wss://relay.snort.social",
        "wss://nostr-pub.wellorder.net"
    ]
)


# ----------------------------- Event Cache -----------------------------

class EventCache:
    def __init__(self, cache_file: str):
        self.cache_file = Path(cache_file)
        self.seen_events = set()
        self.load_cache()

    def load_cache(self):
        if self.cache_file.exists():
            try:
                with open(self.cache_file, 'r') as f:
                    data = json.load(f)
                    self.seen_events = set(data.get('seen_events', []))
                logger.info(f"📂 Cache loaded: {len(self.seen_events)} event IDs")
            except Exception as e:
                logger.warning(f"⚠️ Could not load cache: {e}")
        else:
            logger.info("📂 No cache found, starting fresh")

    def save_cache(self):
        try:
            with open(self.cache_file, 'w') as f:
                json.dump({'seen_events': list(self.seen_events)}, f)
            logger.info(f"💾 Cache saved: {len(self.seen_events)} event IDs")
        except Exception as e:
            logger.error(f"❌ Could not save cache: {e}")

    def is_seen(self, event_id: str) -> bool:
        return event_id in self.seen_events

    def mark_seen(self, event_id: str):
        self.seen_events.add(event_id)


# ----------------------------- Main Logic -----------------------------

from nostr_event_core import (
    hex_from_npub,
    fetch_contacts,
    fetch_events_for_author,
    publish_events_batch,
)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--npub')
    parser.add_argument('--relay')
    parser.add_argument('--max-events', type=int, choices=range(50, 101))
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--verbose', '-v', action='store_true')
    args = parser.parse_args()

    if args.verbose:
        logger.setLevel(logging.DEBUG)
        logger.info("🔊 Verbose logging enabled")

    config = DEFAULT_CONFIG
    if args.npub: config.npub = args.npub
    if args.relay: config.relay = args.relay
    if args.max_events: config.max_events_per_author = args.max_events

    if config.npub == "npub1...":
        logger.error("❌ Set your npub with --npub")
        sys.exit(1)

    logger.info("🧠 Configuration:")
    logger.info(f"   ├─ Relay: {config.relay}")
    logger.info(f"   ├─ Sources: {len(config.source_relays)}")
    logger.info(f"   └─ Max events: {config.max_events_per_author}")

    start_time = time.time()
    cache = EventCache(config.cache_file)

    log_phase("PHASE 1: FETCHING CONTACT LIST")
    pubkey_hex = hex_from_npub(config.npub)
    follows = await fetch_contacts(pubkey_hex, config.source_relays, config.connection_timeout)
    if not follows:
        logger.error("❌ No contacts found")
        return

    log_phase(f"PHASE 2: FETCHING EVENTS FOR {len(follows)} CONTACTS")
    total_new_events = 0
    for i, follow_hex in enumerate(follows):
        logger.info(f"[{i+1}/{len(follows)}] Processing {follow_hex[:16]}...")
        try:
            events = await fetch_events_for_author(
                follow_hex,
                config.source_relays,
                config.max_events_per_author,
                config.connection_timeout
            )
            new_events = [e for e in events if not cache.is_seen(e.get('id', ''))]
            logger.info(f"   └─ New: {len(new_events)}")

            if not args.dry_run:
                published = await publish_events_batch(new_events, config.relay, config.rate_limit_delay)
                total_new_events += published
                for event in new_events:
                    cache.mark_seen(event.get('id', ''))
            else:
                total_new_events += len(new_events)

        except Exception as e:
            logger.error(f"❌ Error: {e}")

    cache.save_cache()
    log_phase("PHASE 3: PUBLISHING EVENTS")
    log_summary(
        total_contacts=len(follows),
        total_fetched=total_new_events,
        published=total_new_events,
        dry_run=args.dry_run,
        start_time=start_time
    )


if __name__ == "__main__":
    asyncio.run(main())