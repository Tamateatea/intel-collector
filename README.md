# intel-collector

Hourly collector for Vincent Niger's intel briefs. GitHub Actions runs `collector.py` every hour:
it reads `sources.yaml`, fetches each source (RSS, JSON API or HTML page, with a real browser for
JavaScript pages), keeps `data/seen.json` so nothing is reported twice, pulls the full text of every
new item, and writes:

- `feed/latest.md`: every item first seen in the last 72 hours, newest first, with a 600-character excerpt
- `feed/latest.json`: the same, machine-readable
- `feed/items/<id>.md`: the full text of each of those items (for deep reading)
- `feed/status.json`: last run time and, per source, ok / failed, items seen, items new
- `data/items/YYYY-MM-DD.jsonl`: the permanent record of every item collected

`sources.yaml` mirrors the "Core sources" tab of the Google Sheet "20261130-Intel sources";
the Sunday review chat keeps the two in step.

Run by hand: `python collector.py` (needs `pip install -r requirements.txt` and `playwright install chromium`).
First run of a source only records what is already there (baseline) and reports nothing.
