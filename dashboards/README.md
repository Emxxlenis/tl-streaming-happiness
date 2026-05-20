# Dashboards — Metabase

The dashboard is built with **Metabase** (http://localhost:3000), which runs
as a Docker container and connects directly to PostgreSQL. Compatible with Ubuntu.

## Required deliverables (PDF §9.3)

Place the following files in this folder:

* `kpi1_mae.png` — Average prediction error (KPI card + MAE/RMSE numbers).
* `kpi2_by_country.png` — Predictions by country (bar chart).
* `kpi3_predicted_vs_actual.png` — Predicted vs actual score (scatter plot).
* `kpi4_trends.png` — Prediction trends over time (line chart).
* `dashboard_overview.png` — Full dashboard screenshot showing all 4 KPIs together.

## Step-by-step setup

### 1. Stack must be running

```bash
docker compose up -d
```

Verify: http://localhost:3000 loads Metabase.

### 2. First-time onboarding wizard

1. Choose language → **Next**.
2. Fill in your name / email / password (local account, any values).
3. **Add your data** → select **PostgreSQL**:

   | Field    | Value      |
   |----------|------------|
   | Name     | `happiness_db` |
   | Host     | `postgres`  ← Docker service name, NOT localhost |
   | Port     | `5432`     |
   | Database | `happiness_db` |
   | User     | `happiness` |
   | Password | `happiness` |

4. **Save** → Finish.

### 3. Create the four KPI questions

Go to **New → Question → Native query → happiness_db** and paste each
query from [`../sql/kpis.sql`](../sql/kpis.sql):

| # | KPI | Query section | Visualization |
|---|-----|---------------|---------------|
| 1 | Average prediction error | `KPI 1` block | Number (KPI card) |
| 2 | Predictions by country | `KPI 2` block | Bar chart (x=country_name, y=prediction_count) |
| 3 | Predicted vs actual | `KPI 3` block | Scatter (x=actual_score, y=predicted_score) |
| 4 | Trends over time | `KPI 4` block | Line chart (x=minute, y=predictions / mae) |

Save each question with a descriptive name.

### 4. Build the dashboard

1. **New → Dashboard** → name it `Happiness Predictions Dashboard`.
2. Click **Add a question** and add all four questions.
3. Arrange and resize the cards.
4. Take a screenshot of the full dashboard.

### 5. KPI explanations

* **KPI 1 — Average prediction error (MAE)**: measures how far the model's
  predictions are from the actual happiness scores on average. Lower is better.
  Also shows RMSE (penalises large errors more) and total prediction count.

* **KPI 2 — Predictions by country**: shows which countries generated the most
  streaming events and how their average predicted score compares to the actual.
  Useful to identify potential bias for specific regions.

* **KPI 3 — Predicted vs actual score**: a scatter plot where each dot is one
  streaming event. Points close to the diagonal (perfect prediction line) indicate
  low error. Clusters far from the diagonal reveal where the model underperforms.

* **KPI 4 — Prediction trends over time**: shows how many predictions were made
  per minute and the rolling MAE, letting operators spot latency spikes or
  degradation in real-time inference quality as the pipeline runs.
