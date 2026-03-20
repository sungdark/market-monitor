"""
Mock test server for Aggregation Pipeline testing
Run this and point example_config.json to it for testing
"""

import asyncio
import json
from aiohttp import web

# Mock data
mock_rest_data = [
    {"timestamp": 1708000000, "value": 42.5, "meta": "test1"},
    {"timestamp": 1708000010, "value": 43.2, "meta": "test2"},
    {"timestamp": 1708000020, "value": 41.8, "meta": "test3"},
]

mock_csv_data = """timestamp,value,unit
1708000000,10.5,C
1708000060,11.2,C
1708000120,12.1,C
"""

async def handle_rest(request):
    return web.Response(text=json.dumps(mock_rest_data), content_type='application/json')

async def handle_csv(request):
    return web.Response(text=mock_csv_data, content_type='text/csv')

async def main():
    app = web.Application()
    app.add_routes([
        web.get('/rest', handle_rest),
        web.get('/csv', handle_csv),
    ])
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, 'localhost', 8080)
    await site.start()
    print("Mock server running on http://localhost:8080")
    print("  - GET /rest -> JSON data")
    print("  - GET /csv -> CSV data")
    await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(main())
