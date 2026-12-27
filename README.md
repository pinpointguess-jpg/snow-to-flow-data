# Snow to Flow online helper

A small job that runs on GitHub every hour. It collects the river, snow and reservoir readings once, works out what's normal for the date, and publishes a few small files. The app opens those instead of doing all that work on the phone.

If the helper is ever down or out of date, the app goes back to downloading from the agencies itself.

## Try it on this Mac first (no GitHub needed)

Open Terminal and paste one of these. The files land in a folder called `out`, which is safe to delete.

One river basin (1704 is the Upper Snake; the others are listed in `regions/west.json`):

    cd ~/Documents/SnowToFlow/online-helper && python3 build.py --only 1704 && python3 build.py --check

The whole West. This needs a USGS key (below) and takes a while. It can be stopped and started again; it carries on where it left off:

    cd ~/Documents/SnowToFlow/online-helper && caffeinate -i python3 build.py --finish

`--finish` waits out USGS's hourly limit and carries on by itself, and `caffeinate` keeps the Mac awake while it works.

If it says USGS's hourly limit was reached, wait an hour and run it again.

## Put it on GitHub

1. Make a free account at github.com.
2. Install GitHub Desktop (desktop.github.com) and sign in.
3. In GitHub Desktop choose File > Add Local Repository and pick this `online-helper` folder. It will say this isn't a repository yet. Click "create a repository", leave the name and location exactly as they are, and click Create Repository.
4. Click Publish repository. Here, change the name to `snow-to-flow-data` and **untick "Keep this code private"**. It has to be public for the free hosting. There is nothing personal in here.
5. On github.com open the new repository, then Settings > Pages. Under Source, choose **GitHub Actions**.
6. Still in Settings, open Secrets and variables > Actions > New repository secret. Name it `USGS_API_KEY`, paste your USGS key, and click Add secret.
7. Add the schedule. On the repository's main page choose Add file > Create new file. For the name, type exactly `.github/workflows/update.yml`. Open `schedule-for-github.txt` from this folder, copy all of it into the big box, and click Commit changes. That starts the first run, which you can watch in the Actions tab.
8. When it turns green, the address is `https://YOUR-NAME.github.io/snow-to-flow-data`. That goes in `Catalog.swift`, on the line `static let helperAddress = ""`.

GitHub builds its own copy of the 15 years of history, so it takes a few hourly runs before every basin is there. Your area comes first.

To check that the app is using it, open Settings in the app and look for "Online helper: Updated ...".

### The free USGS key

USGS limits how many requests can be made each hour, and a whole region needs more than the limit without a key. Get one at https://api.waterdata.usgs.gov/signup. It comes by email.

- **On GitHub:** in the repository go to Settings > Secrets and variables > Actions > New repository secret. Name it `USGS_API_KEY` and paste the key.
- **On this Mac:** paste this into Terminal with your key in place of YOUR-KEY. It saves the key in your home folder, outside this one, so it can't be published by accident.

      echo "YOUR-KEY" > ~/.usgs-key

Never put the key in a file in this folder, because everyone can see these files once they're on GitHub.

### How fresh is it?

Every run gets the newest 15-minute river readings and hourly snow readings. The once-a-day numbers (daily flow, midnight snow depth, reservoir storage) are asked for again about every four hours, since they only change once a day. GitHub sometimes starts scheduled runs late or skips one when it's busy, so expect "about every hour".

To change how often it runs, edit the `cron` line in `.github/workflows/update.yml` on GitHub. `17 * * * *` means 17 minutes past every hour.

## Before the App Store

The app would then also contact GitHub for data, and GitHub can see the internet address of anyone who loads a page. Add GitHub to the privacy policy's list of data services.

## Areas

- `regions/west.json` lists the river basins of the West. Their stations are found automatically and looked up again every week.
- `areas/upper-snake.json` is the area the app shows today, with a hand-picked list of gauges.

- `states/california.json` is California's list of snow sensors and reservoirs. It's made the first time the helper runs; delete it to have it looked up again.

California and Colorado run many of their own stations, so the helper also asks them directly:

- **California** (Department of Water Resources, CDEC): snow sensors and reservoirs that SNOTEL and Reclamation don't list. Its daily snow numbers are read as the day begins, so they're moved back a day to match SNOTEL. Its hourly numbers aren't corrected the way its daily ones are, so they're shifted to match.
- **Colorado** (Division of Water Resources): river gauges that USGS doesn't list. Daily flows come from the state's published record. Readings it marks as ice or shut down for the season are left out, as USGS does with its own. The state allows 600,000 rows a day; the helper stops at 480,000 and carries on the next day, so the first build takes a few days to get every gauge's history.

Gauges are included if they're on a natural stream, still working, and have at least 10 years of record, since "percent of normal" means little with less.

## Where national data can come from

| What | Source | Notes |
|---|---|---|
| River flow and temperature | USGS Water Data | Nationwide. Already used here. |
| Snow in the West and Alaska | NRCS SNOTEL | Already used here. |
| Snow everywhere else, measured | ACIS (NOAA and the Regional Climate Centers) | Daily snow depth and new snow from weather observers. No key needed. |
| Snow everywhere else, estimated | NOAA NOHRSC snow analysis | Depth and snow water on a 1 km grid for the lower 48. |
| Reservoirs | Army Corps of Engineers (CWMS Data API), Reclamation (RISE), USGS lake gauges | Storage or level, depending on the lake. |
| Great Lakes | NOAA CO-OPS for level, NOAA GLERL for surface temperature | Daily or better. |
