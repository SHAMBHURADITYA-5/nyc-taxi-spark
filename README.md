# NYC taxi pipeline in Spark

[![tests](https://github.com/SHAMBHURADITYA-5/nyc-taxi-spark/actions/workflows/tests.yml/badge.svg)](https://github.com/SHAMBHURADITYA-5/nyc-taxi-spark/actions/workflows/tests.yml)

Cleans **103.6 million** New York taxi records in under 7 minutes on an 8 GB laptop, and accounts for every row.

The cleaning turned out to be the whole story. Between the first half of 2024 and the first half of 2025, a routine cleaning script says taxi trips **fell 1%**. They **rose 17%**.

![Trips per month, real against routine cleaning](reports/trips_per_month.png)

## Three rules that delete real trips

About a quarter of the trips in 2025 were booked in an app at a fixed price. Those records look broken, and they aren't.

| Routine rule | What it deletes |
| --- | --- |
| Drop rows with blanks | Every app trip, because that feed never fills in the passenger count |
| Keep only fares above zero | 201,755 paid app trips in June 2025, whose fare line is negative while the total is positive |
| Keep only trips that end after they start | Every trip from vendor 7, which logs the same time for both (67,543 in June 2025) |

| First half of the year | 2024 | 2025 | Change |
| --- | ---: | ---: | ---: |
| All real trips | 19,843,829 | 23,266,722 | **+17.2%** |
| Metered trips | 17,868,694 | 17,887,574 | +0.1% |
| App trips | 1,975,135 | 5,379,148 | +172% |
| After routine cleaning | 17,673,999 | 17,510,448 | **-0.9%** |

Could the app trips just be metered trips recorded twice? I [checked](taxi/double_count.py). At most 1.5% could be.

## How it works

```mermaid
flowchart LR
    A[Monthly files] --> B[Same names and types]
    B --> C[Drop exact repeats]
    C --> D[Give each row a reason or none]
    D -->|no reason| E[Real trips]
    D -->|reason| F[Quarantine]
    E --> G[Daily summary]
    G --> H[Charts and answers]
```

- **Nothing disappears.** Trips, quarantine and repeats must add up to the raw count, or the month fails.
- **Bad timing isn't a bad trip.** A trip with useless times still counts as a trip. It just stays out of the speed figures.
- **Months are independent.** If March breaks, `--redo 2025-03` reruns March alone.
- **A refund takes its trip with it.** Metered refunds are stored as negative copies, so both halves go.

| Where the rows went | Rows |
| --- | ---: |
| Real trips | 100,871,041 |
| Refunds and the trips they cancel | 2,609,714 |
| Nothing charged | 77,146 |
| Impossible distance | 4,136 |
| Wrong month | 1,287 |
| Exact repeats | 6 |

## Did the Manhattan toll speed up taxis?

New York began charging cars to enter lower Manhattan on 5 January 2025. I compared taxi speeds inside the zone with speeds above it, on weekdays from 5am to 9pm.

![Speed change with and without the toll](reports/toll_effect.png)

Inside the zone, speeds rose 1.7% while they fell 1.9% above it. That's a gap of 3.6 points (95% interval 0.9 to 6.1) in the toll's favour.

**I wouldn't call that proof.** The same comparison a year earlier, with no toll, shows a gap of 5.1 points the other way. The two areas weren't moving together to begin with, so this method can't say how much of the change is the toll.

## Is Spark the right tool here?

On one laptop, no. I ran the same query over all 103.6 million rows in both engines, five times each:

| Engine | Median time |
| --- | ---: |
| DuckDB | 0.7 s |
| Spark | 2.5 s |

Spark earns its place when the data outgrows one machine. Most of this code would carry over to a cluster; the file handling and run log would need changing. For this much data, I'd choose DuckDB at work.

## Run it

You'll need Java 17 or newer, and about 4 GB of disk space. The data comes from the [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

```bash
pip install -e ".[dev]"
python -m taxi.download --raw data/raw
python -m taxi.pipeline --raw data/raw --out data/out
python -m taxi.analyse --out data/out --zones data/raw/taxi_zone_lookup.csv
pytest
```

| File | What it does |
| --- | --- |
| [download.py](taxi/download.py) | Fetches the monthly files |
| [clean.py](taxi/clean.py) | The rules |
| [pipeline.py](taxi/pipeline.py) | Runs each month and checks that the rows add up |
| [analyse.py](taxi/analyse.py) | Growth, toll comparison and charts |
| [benchmark.py](taxi/benchmark.py) | Spark against DuckDB |
| [results.json](reports/results.json) | The numbers on this page |
