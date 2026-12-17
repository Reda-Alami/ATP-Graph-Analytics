from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

RESULTS = ROOT / "results" / "graphframes"
FIGURES = ROOT / "docs" / "figures"
DATA = ROOT / "data"

FIGURES.mkdir(parents=True, exist_ok=True)

COLORS = {
    "blue": "#2563EB",
    "green": "#0D9488",
    "orange": "#D97706",
    "red": "#DC2626",
    "purple": "#7C3AED",
    "gray": "#94A3B8",
    "dark": "#1E293B"
}

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 11,
    "axes.titlesize": 15,
    "axes.titleweight": "bold",
    "axes.labelsize": 11,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "savefig.dpi": 300
})


# ==========================================
# UTILITY FUNCTIONS
# ==========================================

def load_result(name):

    directory = RESULTS / name

    files = sorted(directory.glob("part-*.csv"))

    if not files:
        raise FileNotFoundError(
            f"No CSV result found in {directory}"
        )

    return pd.concat(
        [pd.read_csv(file) for file in files],
        ignore_index=True
    )


def save_chart(fig, filename):

    path = FIGURES / filename

    fig.savefig(
        path,
        bbox_inches="tight",
        facecolor="white"
    )

    plt.close(fig)

    print(f"[SUCCESS] {filename}")


# ==========================================
# 01 - DATA QUALITY
# ==========================================

def plot_data_quality():

    matches = pd.read_csv(
        DATA / "match_scores_2020-2022.csv",
        usecols=["winner_id", "loser_id"]
    )

    active_players = pd.concat([
        matches["winner_id"],
        matches["loser_id"]
    ]).dropna().nunique()

    missing_players = len(
        load_result("missing_players")
    )

    available_players = active_players - missing_players

    fig, ax = plt.subplots(figsize=(8, 6))

    ax.pie(
        [available_players, missing_players],
        labels=[
            "Available profiles",
            "Missing profiles"
        ],
        colors=[
            COLORS["blue"],
            COLORS["orange"]
        ],
        autopct="%1.1f%%",
        startangle=90,
        pctdistance=0.80,
        wedgeprops={
            "width": 0.35,
            "edgecolor": "white",
            "linewidth": 3
        }
    )

    ax.text(
        0, 0.06,
        str(active_players),
        ha="center",
        fontsize=32,
        fontweight="bold",
        color=COLORS["dark"]
    )

    ax.text(
        0, -0.13,
        "Active players",
        ha="center",
        fontsize=12
    )

    ax.set_title(
        "ATP Player Profile Coverage",
        pad=25
    )

    save_chart(fig, "01_data_quality.png")


# ==========================================
# 02 - GROUP STANDINGS
# ==========================================

def plot_group_standings():

    df = load_result("group_standings")

    df = df.sort_values(
        ["component", "rank"]
    )

    labels = df["name"].fillna(df["id"])

    fig, ax = plt.subplots(figsize=(11, 7))

    positions = range(len(df))

    ax.barh(
        positions,
        df["wins"],
        color=COLORS["green"],
        label="Victories"
    )

    ax.barh(
        positions,
        df["losses"],
        left=df["wins"],
        color=COLORS["gray"],
        label="Defeats"
    )

    ax.set_yticks(list(positions))
    ax.set_yticklabels(labels)

    ax.invert_yaxis()

    ax.set_xticks([0, 1, 2, 3])
    ax.set_xlim(0, 3.5)

    for i, row in enumerate(df.itertuples()):

        if row.status == "Qualified":

            ax.text(
                3.08, i,
                "Qualified",
                va="center",
                fontsize=9,
                color=COLORS["green"],
                fontweight="bold"
            )

    ax.set_xlabel("Number of matches")

    ax.set_title(
        "ATP Finals 2020 - Group Standings",
        pad=20
    )

    ax.legend(
        loc="upper center",
        bbox_to_anchor=(0.5, -0.10),
        ncol=2,
        frameon=False
    )

    save_chart(fig, "02_group_standings.png")


# ==========================================
# 03 - MAJOR TOURNAMENTS
# ==========================================

def plot_major_tournaments():

    df = load_result("major_matches_by_year")

    pivot = df.pivot_table(
        index="tourn_start_year",
        columns="tourn_type",
        values="total_matches",
        aggfunc="sum",
        fill_value=0
    )

    categories = [
        "Grand Slam",
        "Masters 1000",
        "ATP 500"
    ]

    pivot = pivot.reindex(
        columns=categories,
        fill_value=0
    )

    ax = pivot.plot(
        kind="bar",
        figsize=(10, 6),
        width=0.75,
        color=[
            COLORS["blue"],
            COLORS["green"],
            COLORS["orange"]
        ]
    )

    fig = ax.get_figure()

    for container in ax.containers:

        ax.bar_label(
            container,
            padding=3,
            fontsize=10
        )

    ax.set_title(
        "Major ATP Tournaments - Match Distribution",
        pad=20
    )

    ax.set_xlabel("Year")
    ax.set_ylabel("Number of matches")

    ax.tick_params(
        axis="x",
        rotation=0
    )

    ax.grid(
        axis="y",
        alpha=0.15
    )

    ax.set_axisbelow(True)

    ax.legend(
        title="Tournament category",
        frameon=False
    )

    ax.margins(y=0.15)

    save_chart(fig, "03_major_tournaments.png")


# ==========================================
# 04 - TOP 10 BY VICTORIES
# ==========================================

def plot_top_victories():

    df = load_result("top10_victories")

    df = df.sort_values(
        ["wins", "id"],
        ascending=[False, True]
    )

    fig, ax = plt.subplots(figsize=(10, 7))

    colors = [
        COLORS["blue"] if i == 0
        else COLORS["gray"]
        for i in range(len(df))
    ]

    bars = ax.barh(
        df["player"],
        df["wins"],
        color=colors
    )

    ax.invert_yaxis()

    ax.bar_label(
        bars,
        padding=5,
        fontweight="bold"
    )

    ax.set_title(
        "Top 10 Players by Victories - 2020",
        pad=20
    )

    ax.set_xlabel("Number of victories")

    ax.set_xlim(
        0,
        df["wins"].max() * 1.15
    )

    ax.grid(axis="x", alpha=0.15)
    ax.set_axisbelow(True)

    save_chart(fig, "04_top10_victories.png")


# ==========================================
# 05 - TOP 10 BY PAGERANK
# ==========================================

def plot_top_pagerank():

    df = load_result("top10_pagerank")

    df = df.sort_values(
        ["pagerank", "id"],
        ascending=[False, True]
    )

    fig, ax = plt.subplots(figsize=(10, 7))

    colors = [
        COLORS["green"] if i == 0
        else COLORS["gray"]
        for i in range(len(df))
    ]

    bars = ax.barh(
        df["player"],
        df["pagerank"],
        color=colors
    )

    ax.invert_yaxis()

    ax.bar_label(
        bars,
        fmt="%.3f",
        padding=5,
        fontweight="bold"
    )

    ax.set_title(
        "Top 10 Players by PageRank - 2020",
        pad=20
    )

    ax.set_xlabel("PageRank score")

    ax.set_xlim(
        0,
        df["pagerank"].max() * 1.20
    )

    ax.grid(axis="x", alpha=0.15)
    ax.set_axisbelow(True)

    save_chart(fig, "05_top10_pagerank.png")


# ==========================================
# 06 - EXECUTION PERFORMANCE
# ==========================================

def plot_execution_performance():

    # Measured during the full execution
    # on December 17, 2026.

    timings = {
        "Q1": 16.19,
        "Q2": 4.73,
        "Q3": 2.61,
        "Q4": 1.44,
        "Q5": 20.02,
        "Q6": 9.01,
        "Q7": 2.81,
        "Q8": 11.86
    }

    fig, ax = plt.subplots(figsize=(10, 6))

    colors = [
        COLORS["orange"] if q == "Q5"
        else COLORS["blue"]
        for q in timings
    ]

    bars = ax.bar(
        list(timings.keys()),
        list(timings.values()),
        color=colors,
        width=0.65
    )

    ax.bar_label(
        bars,
        fmt="%.2f s",
        padding=5
    )

    ax.set_title(
        "GraphFrames - Execution Performance",
        pad=20
    )

    ax.set_xlabel("Question")
    ax.set_ylabel("Execution time (seconds)")

    ax.set_ylim(0, 25)

    ax.grid(axis="y", alpha=0.15)
    ax.set_axisbelow(True)

    fig.text(
        0.5, -0.01,
        "Full execution: 72.43 s | Q8 only: 39.08 s",
        ha="center",
        fontsize=10,
        color=COLORS["dark"]
    )

    save_chart(
        fig,
        "06_execution_performance.png"
    )


# ==========================================
# MAIN
# ==========================================

def main():

    print("=" * 50)
    print("ATP GRAPH ANALYTICS - VISUALIZATION")
    print("=" * 50)

    plot_data_quality()
    plot_group_standings()
    plot_major_tournaments()
    plot_top_victories()
    plot_top_pagerank()
    plot_execution_performance()

    print("=" * 50)
    print("ALL VISUALIZATIONS GENERATED")
    print(f"Output directory: {FIGURES}")
    print("=" * 50)


if __name__ == "__main__":
    main()