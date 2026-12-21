# Chicago Taxi KPI Project
 
A dbt + BigQuery project that turns the public Chicago taxi trips dataset into cab-level data marts, feeding a Looker Studio dashboard. Runs are scheduled and deployed with GitHub Actions (CI/CD), and executed through Dagster's dbt integration.
 
**Dashboard (public):** https://datastudio.google.com/s/vM2ueugjmw0
 
- **Source:** `bigquery-public-data.chicago_taxi_trips.taxi_trips`, copied once into the project's own dataset (`dwh_ingestion.raw_chicago__taxi_trips`) to control query cost.

- **Stack:** BigQuery, dbt Core 1.10+ (`dbt-bigquery`, `dbt_utils`), Dagster (dbt asset runner), GitHub Actions, Looker Studio.
- **Main mart grain:** one row per cab per day (`mart_cab_days`).
 
## Contents
 
1. [Project structure](#project-structure)
2. [Setup and running](#setup-and-running)
3. [CI/CD](#cicd)
4. [Metrics definitions](#metrics-definitions)
5. [Answers to the analytical questions](#answers-to-the-analytical-questions)
6. [Investigating a revenue drop](#investigating-a-revenue-drop)
7. [Data notes, assumptions and known limits](#data-notes-assumptions-and-known-limits)
8. [Planned next step: flag anomalous periods](#planned-next-step-flag-anomalous-periods)

## Project structure
 
```
dwh_ingestion.raw_chicago__taxi_trips      raw table; one-off copy that simulates the upstream ETL (out of scope)
        |
        v
staging   stg_chicago_taxi_trips           deduped trips, incremental, partitioned by trip_start_date
        |
        v
curated   fct_trip_label                   trips flagged for exclusion, with a reason. (stub only)
          dim_us_holiday                   US holidays (BigQuery public ml_datasets table)
        |
        v
product   mart_cab_days                    one row per cab per day
          mart_cab_segments                one row per cab, day, segment value
        |
        v
looker    custom query on mart_cab_days    shifts and overwork flags, calculated per dashboard request
          (Data Studio data source)        reads the date range and the thresholds as parameters
```


| Model | Grain | Notes |
|---|---|---|
| `stg_chicago_taxi_trips` | trip | Incremental merge on `unique_key` (the raw table has duplicates). Partitioned by `trip_start_date`, partition filter required. |
| `fct_trip_label` | excluded trip | Reason in `is_excluded_reason`, for example end time before start time. The marts read staging directly, so these trips are still counted. |
| `dim_us_holiday` | holiday date | View over the BigQuery public holiday table. Marts join on `primary_date`. |
| `mart_cab_days` | `report_date` x `taxi_id` | A cab appears only on days it had a trip. Trips with no `taxi_id` are dropped. Report date is trip start date |
| `mart_cab_segments` | `report_date` x `taxi_id` x `dimension` x `dimension_value` | Trips and money by company, payment type, pickup zip, dropoff zip and holiday flag (`holiday` / `not_holiday`). |

Both marts are incremental (`insert_overwrite`, partitioned by `report_date`).

**`mart_cab_days` columns**

| Column | Meaning |
|---|---|
| `trips`, `revenue`, `tips` | Daily volume and money per cab. `revenue` = `SUM(trip_total)`. |
| `trips_with_duration`, `duration_coverage` | Trips with a duration, and their share. Gate for any time-based metric. |
| `trip_seconds` | Total customer time. |
| `first_start_at`, `last_end_at_calc` | First start and last end of the day. End = `trip_start_timestamp + trip_seconds`. |
| `last_end_at_raw` | Latest source `trip_end_timestamp`, for comparison only. |
| `max_intraday_break_minutes` | Longest gap inside the day with no trip running. Each trip's start is compared with the latest end of the cab's earlier trips that day, so overlaps are handled and the value is floored at 0. 480 or more is an 8 hour break. |
| `trips_end_mismatch` | Trips whose source end and calculated end differ by more than 60 minutes. |

Shifts and overwork flags are not columns. They are calculated from these columns (see [question 2](#2-top-100-overworkers-long-hours-without-an-8-hour-break)).

**Tests** (in `_*_models.yml` and `tests/`): `trip_seconds` between 0 and 86,400; `mart_cab_days` unique on `report_date` and `taxi_id`; `dimension` is one of the five segment dimensions; `dimension_value` is never null.

### Dashboard layer: overwork shifts (Looker Studio / Data Studio)
 
The product marts hold facts only. The overwork shifts are calculated by a custom query in the dashboard data source (not a dbt model), so the thresholds can be changed from the report without a rebuild. It reads `mart_cab_days` in the prod dataset (`<project>.dwh_prod_prod.mart_cab_days`) and feeds the "Top 100 Overworker Cabs" table.
 
| Parameter | Meaning |
|---|---|
| `@DS_START_DATE`, `@DS_END_DATE` | The report's date range (text `YYYYMMDD`; "Enable date range parameters" is on for the data source). |
| `@break_hours` | Rest that ends a shift and counts as a break inside a day (8 in the README query). |
| `@long_day_hours` | A shift longer than this is long (12). |
| `@min_coverage` | Minimum `duration_coverage` on every day of the shift (0.8). |
| `@min_shifts` | A cab needs at least this many shifts in the range to be listed (30). |
 

---

## Setup and running

**Prerequisites:** Python 3.12, a Google Cloud project with BigQuery, and credentials (`gcloud auth application-default login`). This specific python version because experience working with this setup (including dependent dbt version) at production env.

```bash
pip install -r requirements.txt
cd product_assets/dbt_dwh_assets
dbt deps
dbt build                                   # all models and tests
dbt build -s mart_cab_days+                 # one model and downstream
dbt run -s mart_cab_days --full-refresh     # Never at production. Only at dev/ci.
```

`profiles.yml` reads `GCP_PROJECT` (required), `DBT_SCHEMA` (default `dwh_dev`) and `BQ_LOCATION` (default `US`).

**Ingestion is out of scope.** `ingestion/raw_chicago__taxi_trips.sql` copies the public table once into a partitioned table (a full scan of the source is about 72 GB). In a real setup a scheduled Python job would load new data from an API or database into that table. Everything after the raw table (cleaning, aggregation, tests, deployment, schedule) is automated.

**Why not full refresh:** 
For schema change (new columns) the current flow is to do full refresh in dev and ddl in bigquery
(add new column to table, update column value only via select and update)
```sql
ALTER TABLE `<project>.<dataset>.mart_cab_days`
ADD COLUMN IF NOT EXISTS long_cab_flag BOOL;

UPDATE `<project>.<dataset>.mart_cab_days` AS d
SET long_cab_flag = COALESCE(s.is_long_cab, FALSE)
FROM (
  SELECT report_date, taxi_id, SUM(trips) >= 1000 AS is_long_cab   -- replace with your real rule
  FROM `<project>.<sandbox_dataset>.mart_cab_days`
  WHERE report_date > '2022-09-20'
  GROUP BY report_date, taxi_id
) AS s
WHERE d.taxi_id = s.taxi_id
  AND d.report_date = s.report_date
  AND d.report_date > '2022-09-20';
```

**Variables**

| Variable | Default | Meaning |
|---|---|---|
| `run_date` | none | Pin the anchor date. |
| `anchor_years` | 4 | The pipeline's "today" is `current_date - anchor_years - 1 day`, because the source ends in the past. |
| `window_years` | 4 | History kept before the anchor. |
| `lookback_days` | 14 (marts), 90 (staging, `fct_trip_label`) | Days recomputed on each incremental run. 14 days so that last 2 weeks metrics updated incase of late trip information update. 90days to recompute any new logic change in filter flags without afecting historical output that relied on historical definitions |

Staging and `fct_trip_label` use a fixed 4-year anchor, so `anchor_years` must not go below 4.

---

## CI/CD

GitHub Actions, authenticated to Google Cloud with Workload Identity Federation (no stored keys).

| Workflow | Trigger | What it does |
|---|---|---|
| `ci.yml` | pull requests, pushes to `main` | `sqlfluff` lint, then `dbt build` twice into `dwh_ci` (full build, then incremental). |
| `run.yml` | daily 17:10 UTC (01:10 MYT/SGT), manual, pushes to `main` touching `product_assets/` | Builds the dbt manifest, then `dagster asset materialize`, which runs `dbt build` into `dwh_prod`. |

For now GitHub Actions handles the automation. Dagster is only a command-line runner; its own server and schedule (commented out in `schedules.py`) are a planned step. The dbt project does not depend on Dagster.

Repository variables: `GCP_PROJECT`, `GCP_WIF_PROVIDER`, `GCP_SERVICE_ACCOUNT`

---

## Metrics definitions

The dashboard uses one row per cab per day (`mart_cab_days`). Values are gross passenger spend (`trip_total`), not company income. **A cab is a vehicle, not a driver.**

| Metric | Definition |
|---|---|
| `# Trips` | Trips reported in the period. |
| `$ Revenue` | `SUM(trip_total)`. Every trip counts. |
| `# Taxi` | Distinct `taxi_id`. Not additive across periods. |
| `# Report Day` | Days in the period with data. The divisor for per-day measures; below 7 for a week means missing days. |
| `revenue_per_day`, `trips_per_day` | Total / `# Report Day`. |
| `active_cab_per_day` | cab-days / `# Report Day`. |
| `revenue_per_cab_day`, `trips_per_cab_day` | Total / cab-days. |
| `days_worked_per_cab` | cab-days / `# Taxi`. |

**Cab-day:** one cab on one day with at least one trip (one row in `mart_cab_days`, so `COUNT(taxi_id)` = cab-days). Example: Cab A ran 7 days, B 3 days and C 2 days in a week: 12 cab-days from 3 cabs, so 12 / 7 = 1.7 active cabs per day. If they earned $2,400, revenue per cab-day = $200. Dividing by cab-days stops a cab that ran 2 days being compared with one that ran 7.

**Link:** `revenue_per_day = active_cab_per_day x revenue_per_cab_day`. A change in revenue per day therefore splits into a supply effect (cabs running) and a productivity effect (revenue per cab-day).

**Conventions**
- Duration is `trip_start_timestamp + trip_seconds`, never `trip_end_timestamp`.
- About 4% of trips have no duration. Read time-based metrics only where `trips_with_duration / trips` is at least 0.8.
---

## Answers to the analytical questions

All three use the last 3 months before the anchor date. Replace `<project>.<dataset>` with your dataset. The dashboard shows the same results.

### 1. Top 100 tip earners

**Definition.** The 100 cabs (`taxi_id`) with the highest total tips over the last 3 months. Tips per trip is shown beside it.

**Assumptions.** "Earn more money" is read as tips. Every trip counts, including trips with no tip. Tips are mainly recorded for card payments (not yet verified), so cash-heavy cabs may look lower.

```sql
DECLARE anchor DATE DEFAULT DATE_SUB(DATE_SUB(CURRENT_DATE('Asia/Singapore'), INTERVAL 4 YEAR), INTERVAL 1 DAY);

SELECT
  taxi_id,
  SUM(tips) AS tips,
  SUM(trips) AS trips,
  ROUND(SAFE_DIVIDE(SUM(tips), SUM(trips)), 2) AS tip_per_trip,
  COUNT(*) AS cab_days
FROM `<project>.<dataset>.mart_cab_days`
WHERE report_date > DATE_SUB(anchor, INTERVAL 3 MONTH)
  AND report_date <= anchor
GROUP BY taxi_id
ORDER BY tips DESC
LIMIT 100;
```

**How to answer from the dashboard** (page **Segment Analysis**)

1. Open the dashboard and go to **Segment Analysis**.
2. Set the date control at the top left to the last 3 months before the anchor date (currently 21 Sep 2022 to 21 Dec 2022).
3. Read the table **Top 100 Tipped Cab**. It has one row per cab, sorted by `$ Tips`. The 100 `taxi_id` values are the answer. Use `$ Tips` (total tips), `# Trips` and `Tip Per Trip` to describe them.
4. Read the table above it (tips by payment type: Credit Card, Mobile, Prcard, Cash and so on). It shows where each cab's tips come from, so you can state how much comes from card payments.
5. Cross-check on **Segment Overview**, table **Payment Summary**: `Tip Per Trip` is about 5.94 for Credit Card and 0.03 for Cash, which supports the assumption that tips are recorded mainly for card payments.
6. Write the finding: how concentrated the tips are (top cab against the 100th) and the typical `Tip Per Trip`.

> **Caution:** do not quote Per Cab Metrics by adding those columns to this table - such as `Days Worked Per Cab`, `Revenue Per Cab Day` or `Trips Per Cab Day`  A cab that took both cash and card on a day is counted twice and cab day logic of one tax_id per day will not happen here
 `$ Tips`, `# Trips`, `Tip Per Trip` and other trip level metrics are not affected.


### 2. Top 100 overworkers

**Rule.** A cab is flagged when it runs a shift longer than 12 hours with **no break of 8 hours or more inside the shift**. A long stretch of work that contains an 8 hour break is not overwork.

- **Break:** a gap of at least 480 minutes with no trip, either between days (previous `last_end_at_calc` to next `first_start_at`) or inside a day (`max_intraday_break_minutes >= 480`).
- **Shift:** a run of cab-days with no break between them. A break between days starts a new shift; a break inside a day does not split it, but stops it being flagged. This catches night shifts that cross midnight.
- **Overwork shift:** longer than 12 hours, no 8 hour break inside, and `duration_coverage >= 0.8` on every day.
- **Ranking:** number of overwork shifts ("regularly"), then hours above 12.
- **Multi-driver flag:** a shift over 24 hours cannot be one driver, so it is counted separately as a likely shared cab.

**Assumptions.** No driver ID exists, so the result is about cabs (a cab with 2 to 3 drivers can look like one long shift). Hours are first start to last end, not only customer time. A cab needs at least 30 shifts to be ranked. The thresholds (8, 12, 80%, 30) are parameters, not facts about the data. Source durations stop at 24 hours, and no trip ends two or more days after it starts.

```sql
DECLARE anchor DATE DEFAULT DATE_SUB(DATE_SUB(CURRENT_DATE('Asia/Singapore'), INTERVAL 4 YEAR), INTERVAL 1 DAY);

WITH days AS (
  SELECT
    taxi_id, report_date, first_start_at, last_end_at_calc,
    max_intraday_break_minutes, duration_coverage,
    TIMESTAMP_DIFF(
      first_start_at,
      LAG(last_end_at_calc) OVER (PARTITION BY taxi_id ORDER BY report_date),
      MINUTE
    ) AS rest_minutes
  FROM `<project>.<dataset>.mart_cab_days`
  -- start 3 days early so a shift at the window edge is complete
  WHERE report_date > DATE_SUB(DATE_SUB(anchor, INTERVAL 3 MONTH), INTERVAL 3 DAY)
    AND report_date <= anchor
),

numbered AS (
  SELECT
    *,
    SUM(IF(rest_minutes IS NULL OR rest_minutes >= 480, 1, 0))
      OVER (PARTITION BY taxi_id ORDER BY report_date) AS shift_no
  FROM days
),

shifts AS (
  SELECT
    taxi_id, shift_no,
    MAX(report_date) AS last_day,
    TIMESTAMP_DIFF(MAX(last_end_at_calc), MIN(first_start_at), MINUTE) / 60 AS total_hours,
    MAX(max_intraday_break_minutes) >= 480 AS has_break_inside,
    MIN(duration_coverage) AS min_coverage
  FROM numbered
  GROUP BY taxi_id, shift_no
),

flagged AS (
  SELECT
    *,
    total_hours > 12 AND NOT has_break_inside AND min_coverage >= 0.8 AS is_overwork_shift
  FROM shifts
  WHERE last_day > DATE_SUB(anchor, INTERVAL 3 MONTH)
)

SELECT
  taxi_id,
  COUNT(*) AS shifts,
  COUNTIF(is_overwork_shift) AS overwork_shifts,
  ROUND(SAFE_DIVIDE(COUNTIF(is_overwork_shift), COUNT(*)), 2) AS overwork_share,
  ROUND(SUM(IF(is_overwork_shift, total_hours - 12, 0)), 1) AS excess_hours,
  ROUND(MAX(total_hours), 1) AS longest_shift_hours,
  COUNTIF(total_hours > 24) AS shifts_over_24h
FROM flagged
GROUP BY taxi_id
HAVING COUNT(*) >= 30
ORDER BY overwork_shifts DESC, excess_hours DESC
LIMIT 100;
```

**How to answer from the dashboard** (page **Segment Analysis**)

1. Open **Segment Analysis** and set the date control to the last 3 months before the anchor date (currently 21 Sep 2022 to 21 Dec 2022).
2. Go to the table **Top 100 Overworker Cabs**. It has one row per cab with `shifts`, `overwork_shifts`, `shifts_over_24h`, `overwork_share`, `excess_hours` and `longest_shift_hours`.
3. **Click the `overwork_shifts` column header** to sort it from high to low. The table opens sorted by `shifts` (the arrow is on that column), so the first rows are the cabs with the most shifts, not the most overwork. The ranking in this README is `overwork_shifts`, then `excess_hours`.
4. Read the 100 `taxi_id` values as the answer. Use `overwork_share` (overwork shifts as a share of all shifts), `excess_hours` (hours above 12 in overwork shifts) and `longest_shift_hours` to describe how severe it is.
5. Treat any cab with `shifts_over_24h` above 0 as a likely shared cab (2 to 3 drivers), because one driver cannot work over 24 hours. In the first 10 rows on 21 Dec 2026, 4 had one such shift.
6. Write the finding: how many cabs are flagged, the typical `overwork_share`, and how many look like shared cabs.

The thresholds (8 hour break, 12 hour long shift, 80% duration coverage, at least 30 shifts) are set in the dashboard data source, see the dashboard layer under Project structure.


### 3. Did US public holidays change the number of trips?

**Method.** Compare trips on each holiday with a baseline: the average of trips on the same weekday within 4 weeks either side, excluding holidays. Same weekday, because trips vary strongly by weekday. The result is the percentage difference per holiday.

**Assumptions.** Holidays come from `bigquery-public-data.ml_datasets.holidays_and_events_for_forecasting` (region US), matched on event date (not date when holiday was observed) 


**How to answer from the dashboard** (page **Segment Overview**)

1. Open **Segment Overview**. The date control at the top left is 21 Sep 2022 to 21 Dec 2022. To include more holidays, widen it to 1 Jun 2022 to 21 Dec 2022, which stays inside one continuous source run and avoids the anomalous months of March to May 2022.
2. Go to the table **Public Holiday Vs Non Holiday**. Its first column is labelled "Company" but the rows are `holiday` and `not_holiday`. `# Report Day` is the number of days in each group.
3. Compare the two rows on `Revenue Per Day`, `Active Cabs Per Day`, `Trips Per Cab Day` and `Revenue Per Trip`. Trips per day is not a column. Work it out as `Active Cabs Per Day` x `Trips Per Cab Day`.
4. Express each as a percentage difference: `holiday / not_holiday - 1`.
5. Write the finding, and say which of supply (cabs running) or productivity (trips per cab-day) moved.

> **Reading on 21 Dec 2026 (21 Sep to 21 Dec 2022, 6 holiday days against 85 other days):**
>
> | | Holiday | Not holiday | Difference |
> |---|---|---|---|
> | Revenue per day | 462,719 | 497,176 | -6.9% |
> | Active cabs per day | 1,962 | 2,064 | -5.0% |
> | Trips per cab-day | 8.20 | 8.96 | -8.5% |
> | Trips per day (cabs x trips per cab-day) | about 16,090 | about 18,500 | -13.0% |
> | Revenue per trip | 28.75 | 26.89 | +6.9% |
>
> Holidays had about 13% fewer trips per day. Fewer cabs ran and each did fewer trips, while revenue per trip rose about 7%

**Limits of the dashboard answer.** It compares plain averages of all holiday days with all other days. It does not match weekdays, so a holiday that falls on a weekend is compared with weekday-heavy averages, and six days is a small sample. The table also groups every holiday into one row. Can be improved by looking at each holiday seperately and comparing the same weekday baseline

### 4. Further insights

**Insight 1: some months have abnormally low key metrics, most likely a sampling error in the source, not a real drop in business.**

| 2022 month | Active cabs per day | Trips per cab-day | Revenue per trip |
|---|---|---|---|
| Mar | 112 | 3.03 | 26.46 |
| Apr | 1,711 | 9.88 | 26.78 |
| May | 555 | 2.10 | 29.45 |
| Jun | 1,924 | 11.08 | 28.89 |

- A normal month has 1,850 to 2,120 active cabs per day, each making 8 to 11 trips.
- In March and May, cabs and trips fall by 60 to 90% while revenue per trip stays normal. The trips that exist look normal; there are just far fewer. That points to missing rows in the source, not lower demand.
- **Business value:** without this check, a revenue drop in these months would be read as a supply or productivity problem and trigger the wrong action, and month-on-month or year-on-year comparisons across them would mislead.
- **Metrics:** trip-level metrics (revenue per trip, tip rate, payment mix) stay usable. Cab-day metrics and volume per day (trips, revenue per day, active cabs, revenue per cab-day) do not.
- **Next step:** label these days and exclude them by default from volume and cab-day metrics (see [Planned next step](#planned-next-step-flag-anomalous-periods)).


---

## Investigating a revenue drop ( An ideal scenario plan)

Work top down: confirm the drop is real, split it into supply and productivity, then find the segment.

```
0. Is the drop real?  missing days, partial week, source gap, sampled month -> fix the data, stop
1. Size it: revenue per day vs d-7, last month, last year (364 days)
2. Split: revenue per day = active cabs per day x revenue per cab-day
   |-- active cabs per day fell  -> SUPPLY
   |      # Taxi fell (fewer cabs) | days worked per cab fell (cabs running fewer days)
   |-- revenue per cab-day fell  -> PRODUCTIVITY
   |      trips per cab-day fell (demand or utilisation) | revenue per trip fell (mix)
3. Locate it: company, payment type, pickup/dropoff zip, holiday flag
4. Rule out calendar (same weekday, holiday) and data causes, then state the cause
```

- **Step 0:** `# Report Day` should be 7 for a week. Compare per-day values, not totals. Check trips per cab-day against neighbouring months, because a very low month points to sampled data. Check `duration_coverage` if a time metric moved.
- **Step 2 bridge:** supply effect = (cabs1 - cabs0) x revenue per cab-day0; productivity effect = cabs1 x (revenue per cab-day1 - revenue per cab-day0). The two add up to the total change.
- **Step 3:** cut the changed metric by `dimension` and `dimension_value` in `mart_cab_segments`. The segment changes sum to the total, so the biggest contributor stands out. A cab that worked for two companies counts in both, so do not add segment cab counts.

---

## Data notes and known limits

- **Cab, not driver.** `taxi_id` is a hashed medallion; one cab can have 2 to 3 drivers.
- **Source gaps.** The public table is missing periods. Keep date ranges inside one continuous run:

  | Continuous run | Days |
  |---|---|
  | 2013-01-01 to 2019-07-01 | 2,373 |
  | 2019-07-30 to 2019-10-01 | 64 |
  | 2022-03-31 to 2022-05-01 | 32 |
  | 2022-05-31 to 2023-12-31 | 580 |

- **Replay anchor.** Because the source stops in the past, `current_date - anchor_years - 1 day` is treated as "today".
- **Anomalous months.** Some months look sampled (very low trips per cab-day). This is an observation, not a confirmed cause. Volume and cab-day metrics from those months can look like a real drop; see insight 1.
- **Rounded times.** Source timestamps are rounded to 15 minutes.
- **Duplicates and overlaps.** Duplicate `unique_key` rows are removed in staging. About 0.12% of cab-days have overlapping trips, which can inflate summed trip seconds slightly.
- **Missing durations.** About 4% of trips; time metrics are gated on `duration_coverage`.
- **Holiday table.** `dim_us_holiday` includes every event in the public table (for example Halloween), not only federal holidays. Restricting it is a planned change.
- **Segment mart.** A cab that worked for two companies in a day appears under both, so segment counts do not add to the fleet total. Charts must filter to one `dimension`.
- **Cost control.** Raw and staging tables require a partition filter, so BigQuery never scans the full source.

---

## Planned next step

Status: **planned, not implemented.**

1. Update fct_trip_label table to build trip level anomaly labelling (label incomplete days due to sampling etc). Then carry this label to mart tables. This removes days with partial data from report and allows cab-day level metrics be more reliable despite data gaps
2. Move scheduling to dagster for production level setup
3. Date anchor (4 years from today) and default incremental update interval (14days for mart, 90days for staging / source tables) can be cleaned up as project level var. Right now its hardcoded at multiple places.
