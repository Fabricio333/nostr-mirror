#!/usr/bin/env python3
"""
Debug script to troubleshoot contact fetching issues
"""

import asyncio
import json
import logging
import websockets
from nostr_event_core import hex_from_npub, connect_with_timeout

logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


async def debug_fetch_contacts(relay: str, pubkey_hex: str, timeout: int = 10):
    """
    Enhanced contact fetching with detailed debugging
    """
    logger.info(f"🔍 Debugging contact fetch for pubkey: {pubkey_hex[:16]}...")
    logger.info(f"🌐 Connecting to relay: {relay}")

    try:
        async with await connect_with_timeout(relay, timeout) as ws:
            sub_id = f"debug-contacts-{int(__import__('time').time())}"
            req = ["REQ", sub_id, {"kinds": [3], "authors": [pubkey_hex], "limit": 10}]

            logger.info(f"📤 Sending request: {json.dumps(req)}")
            await ws.send(json.dumps(req))

            contacts = []
            message_count = 0

            async for message in ws:
                message_count += 1
                logger.debug(f"📥 Message {message_count}: {message[:200]}...")

                try:
                    msg = json.loads(message)
                    logger.debug(f"🔧 Parsed message type: {msg[0]}")

                    if msg[0] == "EVENT":
                        event = msg[2]
                        logger.info(f"📋 Found event ID: {event.get('id', 'unknown')[:16]}...")
                        logger.info(f"📅 Event created_at: {event.get('created_at', 'unknown')}")
                        logger.info(f"🏷️ Event has {len(event.get('tags', []))} tags")

                        # Parse contacts from tags
                        for tag in event.get('tags', []):
                            logger.debug(f"🏷️ Processing tag: {tag[:3] if len(tag) > 2 else tag}")
                            if len(tag) >= 2 and tag[0] == 'p':
                                contacts.append(tag[1])
                                logger.debug(f"👤 Found contact: {tag[1][:16]}...")

                        # Also check content field (some clients store JSON there)
                        content = event.get('content', '')
                        if content:
                            logger.info(f"📄 Event content length: {len(content)} chars")
                            if content.startswith('{'):
                                try:
                                    content_json = json.loads(content)
                                    logger.debug(f"📄 Content is JSON with keys: {list(content_json.keys())}")
                                except:
                                    logger.debug("📄 Content looks like JSON but failed to parse")
                            else:
                                logger.debug(f"📄 Content preview: {content[:100]}...")

                    elif msg[0] == "EOSE":
                        logger.info("✅ End of stored events received")
                        break
                    elif msg[0] == "NOTICE":
                        logger.warning(f"⚠️ Relay notice: {msg[1] if len(msg) > 1 else 'unknown'}")
                    else:
                        logger.debug(f"❓ Unknown message type: {msg[0]}")

                except json.JSONDecodeError as e:
                    logger.error(f"❌ Failed to parse message as JSON: {e}")
                except Exception as e:
                    logger.error(f"❌ Error processing message: {e}")

            logger.info(f"📊 Total contacts found: {len(contacts)}")
            return contacts

    except Exception as e:
        logger.error(f"❌ Connection error: {e}")
        return []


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

        contacts = await debug_fetch_contacts(relay, pubkey_hex)

        if contacts:
            logger.info(f"✅ SUCCESS! Found {len(contacts)} contacts on {relay}")
            logger.info("👥 First few contacts:")
            for j, contact in enumerate(contacts[:5]):
                logger.info(f"   {j + 1}. {contact[:16]}...")
            break
        else:
            logger.warning(f"❌ No contacts found on {relay}")

    return contacts


if __name__ == "__main__":
    asyncio.run(test_multiple_relays())