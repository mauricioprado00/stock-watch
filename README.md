# stock-watch

Live stock prices on a chart page, with spoken alarms. A small Python tool polls
Yahoo Finance for a list of companies and writes files that a single static page
(`index.html`) reads.

Published copy (a snapshot of the data committed here, not live):
https://mauricioprado00.github.io/stock-watch/

## Use

```sh
ln -s "$PWD/stock.py" ~/bin/stock
stock add COST NVDA          # add companies (loads ~4 weeks of history) and track them
stock start                  # track all; --every 10 for a check every 10 s
stock status                 # what is tracked, last price, last update
stock alarm COST '>=1095:sell'
stock stop
stock open COST              # the page in the browser
```

`stock --help` lists every command. On the page, `?` shows the keys: switch
stocks and ranges, page back through history, set alarms and markers, drag to
measure.

## How it works

- One tracker process polls every tracked company in a single request (up to
  20 per request) and keeps under a requests-per-hour budget.
- When tracking starts, the gap since the last stored price is filled with the
  finest bars Yahoo still serves for that age (1-minute up to 29 days back,
  then 5-minute, hourly, daily). The last 7 days are also checked for holes (a request
  that failed, a stop mid-day): any minute with no stored price, pre-market and
  after hours included, gets Yahoo's 1-minute bar.
- Prices are stored per New York trading day in `store/SYMBOL/DAY.jsonl`. The page can
  page back through every stored day; `stock config --page-days N` limits it to the
  last N days (0, the default, keeps them all). `--days` only sets how far back new
  companies are loaded from Yahoo.
- Volume is stored per 1-minute bar in `store/SYMBOL/vol-DAY.jsonl` (time,
  (high+low+close)/3, shares), read every 5 minutes while tracking
  (`stock start ANT --vol-every 60` reads one company's more often). Yahoo has no
  volume outside regular hours. Dragging to measure shows the average, median,
  trimmed mean, the price with the most time spent at it, and VWAP.
- Pre-market (04:00–09:30 New York) and after hours (16:00–20:00) are stored and
  tracked too; the page shades them, and `e` hides them. Yahoo's batch request
  has no extended-hours prices, so then each company is its own request and the
  checks are spaced to fit the budget (6 companies: every 14 s). Turn it off with
  `stock config --extended off`. Open, close, high and low stay the regular
  session's.
- The page loads its data as `<script>` files, so it works straight from disk
  (`file://`). While the tracker runs it also serves a small API on 127.0.0.1
  for setting alarms and markers from the page.
- Alarms and markers are kept in `mine.json` and reach the page as
  `mine-SYMBOL.js`; both are git-ignored, as are the alarm hits
  (`store/*/hits-DAY.json`), so the published copy shows prices only.
- Alarms are spoken with `~/.claude/bin/claude-done` (Piper voice). With
  `stock mail --to ADDR --account N` they are also emailed through `gic-bin`
  (the address is kept in the git-ignored `mail.json`), followed by an email for
  every further 2% a buy alarm's price falls, and by one when a company you bought (a marker labelled "bought", or a
  buy alarm that went off) falls 2% within 10 minutes.

## On the phone

`python3 lan.py` serves the pages to other devices on the home
network; it prints the link (with a key) to open on the phone.
Drag moves in time, hold then drag measures, a tap reads a price, two
taps add a marker, holding the price axis (slide, let go) sets an alarm, a
pinch changes the range. Settings can only be changed on the computer.

## Deploy

Pushing to `main` runs `.github/workflows/deploy-site.yml`, which moves the
`src/stock-watch` submodule of the private repo `githubio-private-pages` to the
new commit; that repo's push publishes mauricioprado00.github.io. It needs the
`SITE_DEPLOY_TOKEN` secret (see the workflow); without it the workflow skips.
