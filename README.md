# WeKnow

Offline repair-manual lookup for field service engineers.

As a biochemical analyzer service engineer, I travel to customer sites to repair different devices. Their service manuals come in mixed formats (HTML/PDF/Word/Excel) and only open on a PC. WeKnow unifies them into an offline, searchable mobile app for on-site use.

## What is open here

- `pipeline.py` — the multi-model translation pipeline used to translate 62,141 manual segments (EN→ZH): tiered model routing, glossary masking, SQLite checkpoint/resume, high-risk segment review and final arbitration.
- `glossary.txt` — bilingual service-engineering terminology glossary.

Manual source texts and translations are not included (copyright); bring your own manuals.

## Pipeline design

- Short low-risk segments: fast model + glossary constraints
- Long segments: stronger model with thinking enabled
- High-risk segments: independent review model, corrections tracked
- Disputed segments: final arbitration model
- Every segment keeps before/after traceability in SQLite

## License

MIT
