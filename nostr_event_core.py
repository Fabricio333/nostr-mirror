# nostr_event_core.py

import time
import json
import logging
import websockets
import asyncio
from typing import List, Dict
import sys

logger = logging.getLogger(__name__)

def hex_from_npub(npub: str) -> str:
    try:
        import bech32
        hrp, data = bech32.bech32_decode(npub)
        if not data:
            raise ValueError("Invalid npub format")
        decoded = bech32.convertbits(data, 5, 8, False)
        return bytes(decoded).hex()
    except ImportError:
        logger.error("Install `bech32` with: pip install bech32")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Error converting npub: {e}")
        sys.exit(1)

async def connect_with_timeout(relay: str, timeout: int = 10):
    try:
        return await asyncio.wait_for(
            websockets.connect(relay, ping_interval=20, ping_timeout=10),
            timeout=timeout
        )
    except Exception as e:
        logger.warning(f"⚠️ Skipping {relay} due to connection error: {e}")
        return None


async def fetch_contacts(pubkey_hex: str, relays: List[str], timeout: int = 10) -> List[str]:
    """
    Fetches the contact list (kind 3) for a given pubkey from multiple relays,
    stopping at the first successful result.
    """
    logger.info(f"🔍 Fetching contact list for pubkey: {pubkey_hex[:16]}...")

    for i, relay in enumerate(relays):
        logger.info(f"\n{'=' * 60}")
        logger.info(f"🌐 [{i + 1}/{len(relays)}] Connecting to relay: {relay}")
        logger.info(f"{'=' * 60}")

        ws = await connect_with_timeout(relay, timeout)
        if not ws:
            logger.warning(f"❌ Could not connect to {relay}, skipping.")
            continue

        try:
            async with ws:
                sub_id = f"contacts-{int(time.time())}"
                req = ["REQ", sub_id, {"kinds": [3], "authors": [pubkey_hex], "limit": 10}]
                logger.debug(f"📤 Sending request: {json.dumps(req)}")
                await ws.send(json.dumps(req))

                contacts = []
                async for message in ws:
                    try:
                        msg = json.loads(message)
                        if msg[0] == "EVENT":
                            event = msg[2]
                            logger.debug(f"📋 Event ID: {event.get('id', 'unknown')[:16]}")
                            logger.debug(f"📅 Created at: {event.get('created_at', 'unknown')}")
                            logger.debug(f"🏷️ Tags count: {len(event.get('tags', []))}")

                            for tag in event.get('tags', []):
                                if len(tag) >= 2 and tag[0] == 'p':
                                    contacts.append(tag[1])
                                    logger.debug(f"👤 Found contact: {tag[1][:16]}...")

                        elif msg[0] == "EOSE":
                            logger.info("✅ End of stored events received")
                            break
                        elif msg[0] == "NOTICE":
                            logger.warning(f"⚠️ Relay notice: {msg[1] if len(msg) > 1 else 'unknown'}")
                        else:
                            logger.debug(f"❓ Unknown message type: {msg[0]}")
                    except json.JSONDecodeError as e:
                        logger.error(f"❌ Failed to parse JSON: {e}")
                    except Exception as e:
                        logger.error(f"❌ Error processing message: {e}")

                if contacts:
                    logger.info(f"✅ SUCCESS! Found {len(contacts)} contacts on {relay}")
                    return list(set(contacts))  # Deduplicate
                else:
                    logger.warning(f"❌ No contacts found on {relay}")
        except Exception as e:
            logger.error(f"❌ Error during WebSocket session on {relay}: {e}")

    logger.error("🚫 Failed to fetch contacts from all relays.")
    return []


async def fetch_events_for_author(pubkey: str, relays: List[str], max_events: int = 75, timeout: int = 10) -> List[Dict]:
    async def fetch_from(relay: str) -> List[Dict]:
        ws = await connect_with_timeout(relay, timeout)
        if not ws:
            logger.warning(f"⚠️ Skipping {relay} for author {pubkey[:16]} due to connection failure.")
            return []

        try:
            async with ws:
                sub_id = f"events-{int(time.time())}"
                req = ["REQ", sub_id, {"authors": [pubkey], "limit": max_events}]
                await ws.send(json.dumps(req))

                events = []
                while True:
                    try:
                        message = await asyncio.wait_for(ws.recv(), timeout=timeout)
                        msg = json.loads(message)

                        if msg[0] == "EVENT":
                            events.append(msg[2])
                        elif msg[0] == "EOSE":
                            break
                        elif msg[0] == "NOTICE":
                            logger.warning(f"🔔 NOTICE from {relay}: {msg[1]}")
                    except asyncio.TimeoutError:
                        logger.warning(f"⏱️ Timeout while waiting for messages from {relay}")
                        break
                    except Exception as e:
                        logger.error(f"❌ Error receiving/parsing message from {relay}: {e}")
                        break

                logger.info(f"📦 Retrieved {len(events)} events from {relay}")
                return events

        except Exception as e:
            logger.error(f"❌ Error during session with {relay}: {e}")
            return []

    # Run all fetches concurrently with asyncio.gather
    results = await asyncio.gather(*(fetch_from(relay) for relay in relays))

    # Flatten and deduplicate
    events_by_id = {}
    for events in results:
        for e in events:
            if 'id' in e:
                events_by_id[e['id']] = e

    return list(events_by_id.values())

async def publish_events_batch(events: List[Dict], relay: str, rate_limit: float = 0.05) -> int:
    count = 0
    try:
        ws = await connect_with_timeout(relay)
        if not ws:
            logger.warning(f"❌ Could not connect to {relay}, skipping publish.")
            return count

        async with ws:
            logger.info(f"📡 Publishing {len(events)} events to {relay}")
            for idx, event in enumerate(events, 1):
                try:
                    await ws.send(json.dumps(["EVENT", event]))
                    count += 1
                    await asyncio.sleep(rate_limit)
                except Exception as e:
                    logger.warning(f"⚠️ Failed to send event {idx}/{len(events)} to {relay}: {e}")
    except Exception as e:
        logger.error(f"❌ Error during publishing to {relay}: {e}")
    return count




async def test_multiple_relays():
    """
    Test contact fetching across multiple relays
    """
    npub = "npub1m9vsm9d8sy0pevcjhenwm4ny6l37dm2hsg4dnusna43ql3n5305qy4zlg4"
    pubkey_hex = hex_from_npub(npub)

    relays = [
        "wss://relay.wearebitcoin.org",
        "wss://nos.lol",
        "wss://relay.damus.io",
        "wss://nostr.wine",
        "wss://relay.nostr.band"
    ]

    logger.info(f"🔍 Testing contact lists across {len(relays)} relays...")
    logger.info(f"👤 Public key: {pubkey_hex}")

    for i, relay in enumerate(relays):
        logger.info(f"\n{'=' * 60}")
        logger.info(f"🌐 [{i + 1}/{len(relays)}] Testing relay: {relay}")
        logger.info(f"{'=' * 60}")

        contacts = await fetch_contacts(relay, pubkey_hex)

        if contacts:
            logger.info(f"✅ SUCCESS! Found {len(contacts)} contacts on {relay}")
            logger.info("👥 First few contacts:")
            for j, contact in enumerate(contacts[:5]):
                logger.info(f"   {j + 1}. {contact[:16]}...")
            break
        else:
            logger.warning(f"❌ No contacts found on {relay}")

    return contacts