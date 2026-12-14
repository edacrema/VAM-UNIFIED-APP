"""Platform-neutral HITL Market Bulletin domain package.

Strictly insulated from FastAPI, sibling services (`price_cache`, `mfi_drafter`,
`seasonal_outlook`), HTTP clients (`requests`, `httpx`), SQL engines, and legacy
VAM runtime globals.
"""
