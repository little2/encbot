"""Compare anonymous Telegram HTTPS latency without sending chat messages.

Run on the bot's deployment host; local results do not describe another server.
This read-only baseline does not measure image upload bandwidth or SendPhoto work.
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import statistics
import sys
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aiohttp import ClientTimeout
from aiogram.client.session.aiohttp import AiohttpSession
from dotenv import dotenv_values

from utils.telegram_gate import capture_telegram_timing
from utils.telegram_http_timing import install_http_trace, capture_http_timing


async def benchmark(*, proxy=None, rounds=3, timeout=15):
    routes = [('direct', None)]
    if proxy:
        routes.append(('configured_proxy', proxy))
    sessions = {name: AiohttpSession(proxy=route_proxy) for name, route_proxy in routes}
    records = []
    try:
        for attempt in range(rounds):
            for name, _ in routes:
                record = {'route': name, 'attempt': attempt + 1}
                events = []
                started = perf_counter()
                try:
                    session = sessions[name]
                    await install_http_trace(session)
                    client = await session.create_session()
                    with capture_telegram_timing(lambda event, **details: events.append((event, details))), \
                            capture_http_timing('anonymous_https_probe'):
                        async with client.get('https://api.telegram.org/', allow_redirects=False,
                                              timeout=ClientTimeout(total=timeout)) as response:
                            await response.read()
                            record['status'] = response.status
                except Exception as exc:
                    # Proxy URLs can contain credentials; never print exception text.
                    record['error_type'] = type(exc).__name__
                record['elapsed_s'] = round(perf_counter() - started, 3)
                summaries = [details for event, details in events if event == 'HTTP汇总']
                if summaries:
                    record['http'] = summaries[-1]
                records.append(record)
                print(json.dumps(record, ensure_ascii=False), flush=True)
    finally:
        for session in sessions.values():
            await session.close()
    summary = {}
    for name, _ in routes:
        successful = [item['elapsed_s'] for item in records
                      if item['route'] == name and 'status' in item]
        summary[name] = {
            'successful_requests': len(successful),
            'median_s': round(statistics.median(successful), 3) if successful else None,
        }
    return {'proxy_configured': bool(proxy), 'summary': summary, 'records': records,
            'scope': 'anonymous HTTPS baseline; no image upload or chat messages'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--env-file', default='.env', help='Read only TELEGRAM_PROXY_URL from this file')
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--timeout', type=float, default=15)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 10 or not 0 < args.timeout <= 60:
        parser.error('rounds must be 1..10 and timeout must be 0..60 seconds')
    configured = dotenv_values(args.env_file) if Path(args.env_file).is_file() else {}
    proxy = os.getenv('TELEGRAM_PROXY_URL', configured.get('TELEGRAM_PROXY_URL') or '').strip()
    result = asyncio.run(benchmark(proxy=proxy or None, rounds=args.rounds, timeout=args.timeout))
    rendered = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(rendered + '\n')
    print(rendered)


if __name__ == '__main__':
    main()
