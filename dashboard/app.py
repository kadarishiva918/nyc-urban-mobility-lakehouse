# =============================================================================
# dashboard/app.py – Streamlit dashboard for NYC Urban Mobility Lakehouse
# =============================================================================
"""
Streamlit Dashboard
===================
Connects to the DuckDB gold-layer database and renders three views:

    1. 📊 Demand by Zone & Hour  – heatmap of trip volumes
    2. 🌧️ Weather Impact          – fare vs precipitation
    3. 💰 Daily Revenue           – time-series of revenue and trips

Run:
    streamlit run dashboard/app.py
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import duckdb
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
DUCKDB_PATH: str = os.environ.get(
    "DUCKDB_PATH", "/opt/airflow/warehouse/nyc_lakehouse.duckdb"
)
SILVER_PATH: str = os.environ.get("DATA_SILVER_PATH", "/opt/airflow/data/silver")

# ── Page setup ────────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="NYC Urban Mobility Lakehouse",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Custom CSS for a polished look
st.markdown(
    """
<style>
    .main-header {
        font-size: 2.2rem;
        font-weight: 700;
        background: linear-gradient(90deg, #f7971e, #ffd200);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
    }
    .metric-card {
        background: #1e2130;
        border-radius: 10px;
        padding: 1rem;
        border: 1px solid #2d3148;
    }
</style>
""",
    unsafe_allow_html=True,
)


@st.cache_resource
def get_connection() -> duckdb.DuckDBPyConnection:
    """Connect to the DuckDB gold database (cached across reruns)."""
    db_path = Path(DUCKDB_PATH)
    if not db_path.exists():
        return None  # type: ignore[return-value]
    return duckdb.connect(str(db_path), read_only=True)


@st.cache_data(ttl=300)
def load_table(table: str) -> "pd.DataFrame":  # noqa: F821
    """Load a gold table into a pandas DataFrame (cached 5 min)."""
    import pandas as pd  # noqa: PLC0415

    con = get_connection()
    if con is None:
        return pd.DataFrame()
    try:
        return con.execute(f"SELECT * FROM {table}").df()  # noqa: S608
    except Exception as exc:
        log.warning("Could not load table %s: %s", table, exc)
        return pd.DataFrame()


# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.image(
        "https://upload.wikimedia.org/wikipedia/commons/4/47/PNG_transparency_demonstration_1.png",
        width=60,
    )
    st.markdown("## 🚕 NYC Urban Mobility Lakehouse")
    st.markdown("---")
    st.markdown("**Data layers:**")
    st.markdown("- 🟤 Bronze — raw Parquet / JSON")
    st.markdown("- ⚪ Silver — cleaned & joined")
    st.markdown("- 🟡 Gold — DuckDB analytics")
    st.markdown("---")
    st.markdown("**Sources:**")
    st.markdown(
        "- [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)"
    )
    st.markdown("- [Open-Meteo](https://open-meteo.com/)")

# ── Header ────────────────────────────────────────────────────────────────────
st.markdown(
    '<p class="main-header">🚕 NYC Urban Mobility Lakehouse</p>', unsafe_allow_html=True
)
st.markdown("*Analysing how New York City weather affects taxi demand & revenue*")

con = get_connection()
if con is None:
    st.warning(
        "⚠️ DuckDB database not found. Run the Airflow pipeline first to generate gold data.",
        icon="⚠️",
    )
    st.info(f"Expected path: `{DUCKDB_PATH}`")
    st.stop()

# ── Tab layout ────────────────────────────────────────────────────────────────
tab1, tab2, tab3, tab4 = st.tabs(
    [
        "📊 Demand by Zone & Hour",
        "🌧️ Weather Impact",
        "💰 Daily Revenue",
        "✅ Data Quality",
    ]
)

# ── Tab 1: Demand Heatmap ─────────────────────────────────────────────────────
with tab1:
    st.subheader("Trip Demand by Zone and Hour of Day")
    df_demand = load_table("demand_by_zone_hour")

    if df_demand.empty:
        st.info("No demand data available yet.")
    else:
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Total Rows", f"{len(df_demand):,}")
        col2.metric("Zones", f"{df_demand['zone_id'].nunique():,}")
        col3.metric("Avg Fare", f"${df_demand['avg_fare'].mean():.2f}")
        col4.metric("Avg Distance", f"{df_demand['avg_distance'].mean():.1f} mi")

        # Hour-of-day vs average trip count (aggregated across zones)
        hourly_agg = (
            df_demand.groupby("hour_of_day")
            .agg(total_trips=("trip_count", "sum"), avg_fare=("avg_fare", "mean"))
            .reset_index()
        )
        fig_hour = px.bar(
            hourly_agg,
            x="hour_of_day",
            y="total_trips",
            color="avg_fare",
            color_continuous_scale="YlOrRd",
            labels={
                "hour_of_day": "Hour of Day",
                "total_trips": "Total Trips",
                "avg_fare": "Avg Fare ($)",
            },
            title="Trip Volume by Hour of Day",
            template="plotly_dark",
        )
        st.plotly_chart(fig_hour, use_container_width=True)

        # Top zones
        top_zones = (
            df_demand.groupby("zone_id")["trip_count"].sum().nlargest(20).reset_index()
        )
        fig_zone = px.bar(
            top_zones,
            x="zone_id",
            y="trip_count",
            title="Top 20 Pickup Zones by Trip Volume",
            template="plotly_dark",
            color="trip_count",
            color_continuous_scale="Viridis",
        )
        st.plotly_chart(fig_zone, use_container_width=True)


# ── Tab 2: Weather Impact ─────────────────────────────────────────────────────
with tab2:
    st.subheader("How Weather Conditions Affect Taxi Demand & Fares")
    df_weather = load_table("weather_impact")

    if df_weather.empty:
        st.info("No weather impact data available yet.")
    else:
        fig_precip = px.bar(
            df_weather.groupby("precip_bucket")
            .agg(
                trips=("trip_count", "sum"),
                avg_fare=("avg_fare", "mean"),
            )
            .reset_index(),
            x="precip_bucket",
            y="avg_fare",
            color="trips",
            color_continuous_scale="Blues",
            title="Average Fare by Precipitation Bucket",
            template="plotly_dark",
            labels={
                "precip_bucket": "Precipitation",
                "avg_fare": "Avg Fare ($)",
                "trips": "Total Trips",
            },
        )
        st.plotly_chart(fig_precip, use_container_width=True)

        col_a, col_b = st.columns(2)
        with col_a:
            fig_temp = px.scatter(
                df_weather,
                x="avg_temp_c",
                y="avg_fare",
                size="trip_count",
                color="precip_bucket",
                title="Temperature vs Average Fare",
                template="plotly_dark",
            )
            st.plotly_chart(fig_temp, use_container_width=True)

        with col_b:
            snow_agg = (
                df_weather.groupby("is_snow")
                .agg(
                    avg_fare=("avg_fare", "mean"),
                    avg_tip=("avg_tip", "mean"),
                )
                .reset_index()
            )
            snow_agg["condition"] = snow_agg["is_snow"].map(
                {True: "Snow", False: "No Snow"}
            )
            fig_snow = px.bar(
                snow_agg,
                x="condition",
                y=["avg_fare", "avg_tip"],
                barmode="group",
                title="Fare & Tips: Snow vs No Snow",
                template="plotly_dark",
            )
            st.plotly_chart(fig_snow, use_container_width=True)


# ── Tab 3: Daily Revenue ──────────────────────────────────────────────────────
with tab3:
    st.subheader("Daily Revenue & Trip Volume Over Time")
    df_rev = load_table("daily_revenue")

    if df_rev.empty:
        st.info("No revenue data available yet.")
    else:
        col1, col2, col3 = st.columns(3)
        col1.metric("Total Revenue", f"${df_rev['total_revenue'].sum():,.0f}")
        col2.metric("Total Trips", f"{df_rev['total_trips'].sum():,}")
        col3.metric("Avg Daily Revenue", f"${df_rev['total_revenue'].mean():,.0f}")

        fig_rev = go.Figure()
        fig_rev.add_trace(
            go.Scatter(
                x=df_rev["date"],
                y=df_rev["total_revenue"],
                name="Revenue ($)",
                line={"color": "#ffd200", "width": 2},
            )
        )
        fig_rev.add_trace(
            go.Bar(
                x=df_rev["date"],
                y=df_rev["total_trips"],
                name="Trips",
                yaxis="y2",
                opacity=0.3,
                marker_color="#4a9eff",
            )
        )
        fig_rev.update_layout(
            title="Daily Revenue and Trip Count",
            template="plotly_dark",
            yaxis={"title": "Revenue ($)"},
            yaxis2={"title": "Trips", "overlaying": "y", "side": "right"},
            legend={"x": 0, "y": 1},
        )
        st.plotly_chart(fig_rev, use_container_width=True)

        # Highlight rainy days
        df_rev["color"] = df_rev["had_precipitation"].map(
            {True: "🌧️ Rain", False: "☀️ Dry"}
        )
        fig_precip_rev = px.box(
            df_rev,
            x="color",
            y="total_revenue",
            color="color",
            color_discrete_map={"🌧️ Rain": "#4a9eff", "☀️ Dry": "#ffd200"},
            title="Revenue Distribution: Rainy vs Dry Days",
            template="plotly_dark",
        )
        st.plotly_chart(fig_precip_rev, use_container_width=True)

# ── Tab 4: Data Quality (GE validation results) ──────────────────────────────
with tab4:
    st.subheader("Great Expectations — Silver Layer Validation Results")
    st.markdown(
        "Validation is run by the `quality_checks` Airflow task after every "
        "`bronze_to_silver` job.  Results below reflect the **most recent** "
        "partition found in the silver layer."
    )

    # Find most-recent silver partition
    silver_root = Path(SILVER_PATH) / "trips"
    parquet_files: list[Path] = []
    if silver_root.exists():
        parquet_files = sorted(silver_root.rglob("*.parquet"), reverse=True)

    if not parquet_files:
        st.info(
            "No silver data found yet.  Run the Airflow pipeline to generate validation data."
        )
    else:
        # Re-run the GE checks on the most recent partition directly from the dashboard
        import sys  # noqa: PLC0415

        sys.path.insert(0, str(Path(__file__).parent.parent))
        try:
            import great_expectations as ge  # noqa: PLC0415
            import pandas as pd  # noqa: PLC0415

            # Discover the latest year/month partition
            latest_file = parquet_files[0]
            parts = latest_file.parts
            year_part = next((p for p in parts if p.startswith("year=")), None)
            month_part = next((p for p in parts if p.startswith("month=")), None)
            year_str = year_part.split("=")[1] if year_part else "?"
            month_str = month_part.split("=")[1] if month_part else "?"

            st.caption(
                f"Latest partition: **{year_str}-{month_str}** | {len(parquet_files):,} Parquet file(s)"
            )

            df_silver = pd.concat(
                [pd.read_parquet(p) for p in parquet_files[:10]],  # cap at 10 files
                ignore_index=True,
            )
            ge_df = ge.from_pandas(df_silver)

            checks_config = [
                ("pickup_ts exists", ge_df.expect_column_to_exist("pickup_ts")),
                ("PULocationID exists", ge_df.expect_column_to_exist("PULocationID")),
                ("total_amount exists", ge_df.expect_column_to_exist("total_amount")),
                (
                    "temperature_2m exists",
                    ge_df.expect_column_to_exist("temperature_2m"),
                ),
                (
                    "pickup_ts not null",
                    ge_df.expect_column_values_to_not_be_null("pickup_ts"),
                ),
                (
                    "PULocationID not null",
                    ge_df.expect_column_values_to_not_be_null("PULocationID"),
                ),
                (
                    "trip_distance in range",
                    ge_df.expect_column_values_to_be_between(
                        "trip_distance", min_value=0.1, max_value=200.0
                    ),
                ),
                (
                    "fare_amount in range",
                    ge_df.expect_column_values_to_be_between(
                        "fare_amount", min_value=2.50, max_value=5000.0
                    ),
                ),
                (
                    "passenger_count in range",
                    ge_df.expect_column_values_to_be_between(
                        "passenger_count", min_value=1, max_value=8
                    ),
                ),
                (
                    "temperature_2m ≥90% filled",
                    ge_df.expect_column_values_to_not_be_null(
                        "temperature_2m", mostly=0.90
                    ),
                ),
                (
                    "row count > 0",
                    ge_df.expect_table_row_count_to_be_between(
                        min_value=1, max_value=None
                    ),
                ),
            ]

            passed = sum(1 for _, r in checks_config if r["success"])
            failed = len(checks_config) - passed
            pct = 100.0 * passed / max(len(checks_config), 1)

            # Summary metrics
            qcol1, qcol2, qcol3 = st.columns(3)
            qcol1.metric("✅ Checks Passed", f"{passed} / {len(checks_config)}")
            qcol2.metric("❌ Checks Failed", str(failed))
            qcol3.metric("Pass Rate", f"{pct:.0f}%")

            if failed == 0:
                st.success("All data quality checks passed! ✅")
            else:
                st.error(f"{failed} check(s) failed — review details below.")

            st.markdown("---")
            st.markdown("**Check-by-check results:**")

            for label, result in checks_config:
                icon = "✅" if result["success"] else "❌"
                color = "green" if result["success"] else "red"
                with st.expander(f"{icon} {label}", expanded=not result["success"]):
                    st.json(
                        {
                            "success": result["success"],
                            "expectation_type": result["expectation_config"][
                                "expectation_type"
                            ],
                            "result": result.get("result", {}),
                        }
                    )

        except ImportError:
            st.warning(
                "great_expectations is not installed in the dashboard environment.  "
                "Run `pip install great-expectations==0.18.19` or check `requirements.txt`."
            )
        except Exception as exc:  # noqa: BLE001
            st.error(f"Could not run validation: {exc}")
