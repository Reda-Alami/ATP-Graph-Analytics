# ATP Graph Analytics

Distributed tennis graph analytics with Apache Spark, Scala, GraphX and GraphFrames.

## Project overview

- **ATP Finals 2015 (GraphX):** directed match graph, win/loss statistics, weighted rankings, head-to-head analysis and PageRank.
- **ATP World Tour 2020–2022 (GraphFrames):** CSV ingestion, graph construction, tournament subgraphs, group qualification and player rankings.

## Technology stack

Java 11 · Scala 2.12.18 · Spark 3.5.0 · GraphX · GraphFrames 0.9.3 · sbt 1.13.0 · IntelliJ IDEA

## Repository structure

```text
data/
src/main/scala/graphx/
src/main/scala/graphframes/
src/test/scala/
project/
docs/
results/
build.sbt
```

## Getting started

Open the repository as an sbt project in IntelliJ IDEA using Java 11.

```bash
sbt compile
sbt "Test / runMain EnvironmentTest"
```

Place `player_overviews.csv`, `match_scores_2020-2022.csv` and `tournaments_2020-2022.csv` in `data/` for the GraphFrames module. Source CSVs are excluded from version control. The GraphX module uses the 2015 match data provided in the assignment.

## Contributors

- Reda El Alami Idrissi — GraphFrames, data processing and integration.
- Othmane Baddir — GraphX and graph analytics.

## Academic context

Final Apache Spark project, Méga Données II — Euromed University of Fes. Supervised by Prof. Mountasser Imadeddine.

## Status

Under development. Results and module execution instructions will be documented after implementation.
