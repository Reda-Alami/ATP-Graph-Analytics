# ATP Graph Analytics

![Scala](https://img.shields.io/badge/Scala-2.12.18-DC322F?logo=scala)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-E25A1C?logo=apachespark)
![GraphX](https://img.shields.io/badge/GraphX-3.5.0-blue)
![GraphFrames](https://img.shields.io/badge/GraphFrames-0.9.3-green)
![Python](https://img.shields.io/badge/Python-Visualization-3776AB?logo=python)
![Java](https://img.shields.io/badge/Java-11-orange)

## Project Overview

ATP Graph Analytics is a distributed graph processing and analytics project built with Apache Spark, GraphX and GraphFrames.

The project transforms professional tennis match data into directed graphs to analyze player performance, tournament structures, connected components and player importance using graph-based algorithms.

## Key Features

- Distributed data ingestion and preprocessing using Spark SQL.
- Data quality assessment and missing player profile management.
- Directed graph construction with referential integrity validation.
- Dynamic tournament analysis and subgraph extraction.
- Automatic group detection using Connected Components.
- Player qualification based on graph degree metrics.
- Player ranking using OutDegree and PageRank.
- Modular Scala architecture with reusable components.
- Selective execution and performance monitoring.
- Automated CSV exports and Python-based visualizations.

## Technology Stack

| Technology | Purpose |
|---|---|
| Apache Spark | Distributed data processing |
| Scala | Core application development |
| Spark SQL | Data transformation and aggregation |
| GraphX | RDD-based graph processing |
| GraphFrames | DataFrame-based graph analytics |
| sbt | Dependency management and compilation |
| Python | Analytics visualization |
| Pandas | Result processing |
| Matplotlib | Chart generation |
| Git and GitHub | Collaborative development |

## System Architecture

```mermaid
flowchart TD
    A[ATP CSV Datasets] --> B[Spark SQL]
    B --> C[Data Cleaning and Validation]
    C --> D[GraphFrames Construction]
    D --> E[Tournament Analytics]
    D --> F[Connected Components]
    D --> G[OutDegree and PageRank]
    E --> H[CSV Export]
    F --> H
    G --> H
    H --> I[Python and Pandas]
    I --> J[Matplotlib Visualizations]
    K[ATP Finals 2015] --> L[GraphX Analytics]
```

## Project Structure

```text
ATP-Graph-Analytics/
├── data/
├── src/
│   ├── main/scala/
│   │   ├── graphx/
│   │   └── graphframes/
│   │       ├── ATPWorldTourAnalysis.scala
│   │       ├── SparkConfig.scala
│   │       ├── DataLoader.scala
│   │       ├── GraphBuilder.scala
│   │       ├── TournamentAnalytics.scala
│   │       ├── GroupAnalytics.scala
│   │       ├── PlayerRanking.scala
│   │       └── ResultExporter.scala
│   └── test/scala/
├── visualization/
│   ├── generate_charts.py
│   └── requirements.txt
├── results/
│   ├── graphx/
│   └── graphframes/
├── docs/
│   ├── figures/
│   ├── screenshots/
│   └── report/
├── project/
├── build.sbt
└── README.md
```

## Dataset Overview

The GraphFrames module processes ATP tournament data covering the period 2020–2022.

| Dataset | Records |
|---|---:|
| Player profiles | 10,912 |
| Match results | 9,725 |
| Tournaments | 222 |

Source datasets must be placed in the `data/` directory.

- `player_overviews.csv`
- `match_scores_2020-2022.csv`
- `tournaments_2020-2022.csv`

The original datasets are not distributed with the repository.

## GraphX Analytics — ATP Finals 2015

The GraphX module implements 13 graph analytics tasks using
an RDD-based directed graph representing the ATP Finals 2015.

### Tournament Statistics

| Metric | Result |
|---|---:|
| Players | 8 |
| Matches | 15 |
| Group-stage matches | 12 |
| Semi-finals | 2 |
| Final | 1 |
| Total academic points | 33 |
| Successful validation checks | 13/13 |

### Player Rankings

| Player | Points | Victories | PageRank |
|---|---:|---:|---:|
| Novak Djokovic | 18 | 4 | 3.383107 |
| Roger Federer | 8 | 4 | 3.266508 |
| Rafael Nadal | 3 | 3 | 0.390947 |
| Stan Wawrinka | 2 | 2 | 0.274349 |
| Andy Murray | 1 | 1 | 0.192525 |
| Kei Nishikori | 1 | 1 | 0.192525 |
| David Ferrer | 0 | 0 | 0.150020 |
| Tomas Berdych | 0 | 0 | 0.150020 |

PageRank is computed on the reversed match graph with
a tolerance of 0.0001 and a reset probability of 0.15.

### Interactive Dashboard

The GraphX module includes a standalone interactive dashboard
built with HTML, CSS, JavaScript and SVG.

Features include:

- Interactive directed graph visualization.
- Tournament phase filtering.
- Player selection and individual statistics.
- Dynamic rankings by points, victories and PageRank.
- Match history exploration.
- GraphX validation summary.

The dashboard uses a static snapshot of validated GraphX
results and does not require a running Spark instance.

[View Dashboard Source](docs/graphx-dashboard.html)

### Run GraphX Analytics

```bash
sbt "runMain graphx.ATPFinals2015"
```

### Open Interactive Dashboard on macOS

```bash
open docs/graphx-dashboard.html
```

## GraphFrames Analytics Results

### Data Quality and Graph Construction

The preprocessing pipeline identifies duplicate records and missing player profiles while preserving all match relationships.

| Metric | Result |
|---|---:|
| Cleaned player profiles | 10,911 |
| Graph vertices | 11,247 |
| Graph edges | 9,725 |
| Active players | 695 |
| Missing player profiles | 336 |
| Unmatched edge identifiers | 0 |

![Data Quality](docs/figures/01_data_quality.png)

### ATP Finals 2020 — Group Detection

Connected Components automatically identifies the two tournament groups by analyzing Round Robin match relationships.

- 8 participating players.
- 12 group-stage matches.
- 2 connected components.
- 4 qualified players.

![Group Standings](docs/figures/02_group_standings.png)

### Major Tournament Analysis

The major tournament subgraph includes Grand Slam, Masters 1000 and ATP 500 competitions.

| Category | Matches |
|---|---:|
| Grand Slam | 2,517 |
| Masters 1000 | 1,699 |
| ATP 500 | 1,372 |
| **Total** | **5,588** |

![Major Tournaments](docs/figures/03_major_tournaments.png)

### Player Ranking — OutDegree

OutDegree measures player performance based on the number of outgoing match edges, representing victories.

![Top 10 Victories](docs/figures/04_top10_victories.png)

### Player Ranking — PageRank

PageRank is applied to the reversed match graph to estimate player importance based on the structure of the competition network.

![Top 10 PageRank](docs/figures/05_top10_pagerank.png)

Both methods identify Novak Djokovic as the leading player within the selected dataset. Eight players appear in both top-ten rankings.

These experimental rankings are not intended to reproduce the official ATP ranking system.

## Execution Performance

The modular architecture supports selective execution, lazy initialization and targeted caching.

| Execution Mode | Measured Time |
|---|---:|
| Full execution — 8 questions | 72.43 s |
| Selective execution — Question 8 | 39.08 s |
| Time saved | 33.35 s |
| Relative time reduction | 46.04% |

![Execution Performance](docs/figures/06_execution_performance.png)

These measurements were obtained on a local Intel macOS environment using two Spark execution threads. The comparison illustrates the benefit of executing only the required analyses rather than the entire pipeline.

## Getting Started

### Prerequisites

- Java 11
- sbt
- Python 3 with compatible Pandas and Matplotlib versions
- ATP source datasets

### Clone the repository

```bash
git clone https://github.com/Reda-Alami/ATP-Graph-Analytics.git

cd ATP-Graph-Analytics
```

### Compile the project

```bash
sbt clean compile
```

### Execute all GraphFrames analyses

```bash
sbt "runMain graphframes.ATPWorldTourAnalysis all"
```

### Execute selected analyses

```bash
sbt "runMain graphframes.ATPWorldTourAnalysis 5,6"
```

### Execute player ranking only

```bash
sbt "runMain graphframes.ATPWorldTourAnalysis 8"
```

### Export analytics results

```bash
sbt "runMain graphframes.ATPWorldTourAnalysis all --export"
```

The application generates 12 CSV result datasets under `results/graphframes/`.

### Generate visualizations

```bash
python3 -m venv .venv

source .venv/bin/activate

python -m pip install -r visualization/requirements.txt

python visualization/generate_charts.py
```

The generated charts are stored in `docs/figures/`.

## Contributors

| Contributor | Responsibilities |
|---|---|
| Reda El Alami Idrissi | GraphFrames, data preprocessing, modular architecture, result exports, visualization and integration |
| Othmane Baddir | GraphX, ATP Finals 2015, graph modeling and graph analytics |

## Academic Context

Final Apache Spark Project — Big Data Engineering.

Euromed University of Fes (UEMF).

Academic Supervisor: Prof. Mountasser Imadeddine.

## Project Status

## Project Status

- GraphX analytics: Completed — 13/13 tasks.
- GraphFrames analytics: Completed — 8/8 tasks.
- CSV result exports: Completed.
- Automated data visualization: Completed.
- Interactive GraphX dashboard: Implemented.
- Integration and regression testing: Completed.
- GitHub branch integration: Completed.
- Final technical report: In progress.
