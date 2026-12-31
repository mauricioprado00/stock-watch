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
stock alarm COST 'vol>=500K:busy'   # at least 500,000 shares in one minute
stock stop
stock open COST              # the page in the browser
```

`stock --help` lists every command. On the page, `?` lists every key and
gesture: type to search, the arrows to move, Enter to do it.

The ▴ at the top (or `L`) folds the list of stocks into one line with the day's biggest moves, up or down, as many as fit.
The ▴ by the ranges (or `i`) hides the buttons: every row of intervals, the graphs' buttons, the list of alarms, the alarm and marker buttons, the settings (⚙), and the averages' labels.

The MA button (or `m`) adds moving average lines: number of bars, bar size (1m,
5m, 1h, 1 day), simple or exponential. They are worked out from every stored
price, whatever range is shown, and kept in the browser. Older days are stored
every 5 minutes or hourly, so 1m and 5m lines start where prices are that fine.
With extended hours hidden (`e`), the intraday bars leave them out too.
Pointing at the chart shows how far the price is from each line, in % of the average.
Each line can have dashed lines a set percentage below or above it (-20, -35); click its label to edit it.
The bell on its label sets an alarm, with your own words, for when the stock shown reaches the average or one
of its dashed lines. The lines are on every stock, their alarms only on the one you set them on; the tracker
checks them, so they go off with the page closed too. They count extended hours, whether shown or not.
The 👁 on a label hides or shows that average, and `S` all of them; hidden ones keep their settings and alarms.

The Vol button (or `v`) draws the volume as a smooth wave behind the price, on any range and in history too.
It always fits the chart: height is in proportion to the shares traded per minute in the time shown, except the
busiest 3%, mostly the open and the close, which is squeezed under 90% of the chart's height. While tracking, it ends at the
last volume read, up to 5 minutes ago. Where no volume is stored (outside regular hours, some older days) there is no wave.

The Candles button (or `k`) draws the price as candles. The buttons above the chart set the time each one covers: 1, 5, 15 or
30 minutes, 1 hour, 1 day, or zoom, which picks one that fits the time shown. Bars start at the open, as the averages' do. They are
made from the stored prices, one a minute on earlier days, so their wicks can be shorter than a broker's.

The MACD button (or `M`) draws MACD 12 26 9 on closing prices under the chart: the MACD line (blue), its signal (orange) and the
gap between them as bars, paler while it closes. It has its own buttons for the bars it is worked out from, apart from the candles'.
Bars of 1 hour or less include pre-market and after hours while those are shown (`e`), as the averages do. It never looks ahead.

The Vol/min button (or `V`) draws the volume in its own graph at the very bottom: a bar for the shares traded in each minute.
Where there is no room for a bar a minute, each covers 2 to 60 minutes, or a day, and shows their average per minute;
older days are only stored in 5-minute or hourly bars, so theirs are averages too. Bars far above the rest, mostly the open and
the close, are cut and get a light top. Point at one for its number.

The Open+close button (or `o`) shows only the first and last 20 minutes of each trading session, side by side: one
session on Day, every session of the time shown on 1 day or longer. On a shorter range it switches to Day. The number at the
bottom of each block is how far the price moved in it, from the official open and to the official close. Averages and
measurements still use every stored price. Markers from the hours between are hidden, days stored hourly are left out,
and crypto, which never closes, doesn't have it.

The dy/dx button (or `s`) adds a graph of the price's slope under the chart, on any range: above the middle line the price
was rising, below it falling, and the further away, the faster. Single trades jump too much for a slope, so each value is that
of the straight line that best fits the prices around it; the graph says over how much time, and whether it is per minute,
hour or trading day. Jumps between sessions don't count, except on ranges of 30 days or more, which follow the trend across days.

The d²y/dx² button (or `c`) adds the second derivative, in a graph of its own, with or without the slope: green where the slope
is growing (a rise speeding up, or a fall slowing down), red where it is shrinking (a rise slowing down, or a fall speeding up).
It is the bend of the parabola that best fits the prices around each moment, over twice the slope's time, as bends are harder to
tell from noise. It is in dollars per minute², hour² or day²: by how much the slope changes each minute, hour or day.

The detail buttons above those two graphs set how much time each value looks at. "zoom", the default, is a share of the time
shown, so the graphs change as you zoom. 5 seconds to 30 days are fixed: a moment then has the same value at any zoom and range,
and both graphs use the same time. Up to 2 hours, jumps between sessions never count. Days are trading days one after the other
(calendar days for crypto), and there the jumps do count, so 2 or 7 days show the trend across them. Shorter shows more and noisier detail. Where prices are
further apart than that (days before today are stored by the minute), the nearest few are used, and the graph says so.

The Trend button (or `t`) adds a third graph: how fast the price was moving over the time *before* each moment, never looking at
anything later. dy/dx and d²y/dx² look to both sides instead, so they follow a turn sooner but know what came next. It has its
own buttons, with the same choices. Up to 2 hours, and with "zoom" on less than 30 days, every moment has its value; early in a
session it reaches into the end of the one before, without the jump between them. Over days there is one value for each trading
day, in dollars per day, from the days before it and its own first 10 minutes after the open (for crypto, after midnight in New
York); there the jumps count, and a day has no value until at least half of that time is stored before it.
Until those 10 minutes are over (in pre-market too) the graph still shows the day before's value. "zoom" on 30 days or
more works like the days. Prices weigh by the time they stand for, as older days are stored further apart.

The Trend slope button (or `T`) adds the slope of that trend, in a graph of its own, with or without the trend: green where the
trend is growing (a rise speeding up, or a fall slowing down), red where it is shrinking. It uses the same buttons and never looks
ahead either. Over days it is the change of the trend since the day before; otherwise the slope of the Trend graph over a 10th of
the trend's time (at least its last two values), short enough to turn when the trend does.

The Trend slope's slope button (or `u`) adds the slope of the Trend slope graph: it crosses zero where that one peaks (green to
red) or bottoms out (red to green). Over days it is the change since the day before; otherwise it looks at an 80th of the trend's
time (at least two values). As it never looks ahead, it crosses just after the turn: about a minute with a trend over 2 hours.

The Smooth slope button (or `y`) is a calmer version of it: the straight line that best fits the trend over as much time as the
trend itself looks at (with 7 days, the trend of the day and of the 7 before it). It never looks ahead either, but it turns later:
when the trend has just turned it can still point the other way.

Scrolling up or down over the chart (two fingers on a touchpad, or the wheel; pinching too) zooms in and out in time around
the pointer, from about a minute to all that is stored. Zooming out of a day brings in the sessions next to it, without the
empty hours between. The dashed button beside the ranges says how much time is shown; clicking it, or Esc, goes back to the range.
Swiping sideways still moves in time.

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
- A volume alarm (`+ volume alarm`, or a click in the Vol/min graph in add-alarm mode) goes off when at least that many shares
  trade in one minute, and again only after 5 minutes in a row under the level. The opening minute and the closing auction
  don't count. A company with one has its volume read every minute, or less often when the request budget is short.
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
