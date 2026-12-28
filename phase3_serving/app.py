import streamlit as st
import pandas as pd
import plotly.express as px

st.set_page_config(
    page_title="GlobalMart Warehouse Dashboard",
    page_icon="📦",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Stronger custom styling
st.markdown("""
<style>
    .main {background-color: #f5f7fa;}
    .header {font-size: 2.4rem; color: #0d47a1; font-weight: 800; margin-bottom: 0;}
    .subheader {color: #546e7a; font-size: 1.1rem;}
    div[data-testid="metric-container"] {
        background-color: #ffffff;
        border: 1px solid #e0e0e0;
        padding: 15px;
        border-radius: 12px;
        box-shadow: 0 2px 6px rgba(0,0,0,0.08);
        border-left: 6px solid #1976d2;
    }
    .stSelectbox label {font-weight: 600; color: #0d47a1;}
</style>
""", unsafe_allow_html=True)

@st.cache_data
def load_data():
    df = pd.read_parquet(r"C:\tmp\warehouse_iot_silver")
    df["primary_metric"] = pd.to_numeric(df["primary_metric"], errors="coerce")
    df["secondary_metric"] = pd.to_numeric(df["secondary_metric"], errors="coerce")
    return df

df = load_data()

st.markdown('<p class="header">📦 GlobalMart Warehouse Operations Dashboard</p>', unsafe_allow_html=True)
st.markdown('<p class="subheader">EVEN Track – Warehouse IoT | Local Silver data • Cached with @st.cache_data</p>', unsafe_allow_html=True)
st.write("")

# Sidebar
with st.sidebar:
    st.header("🔍 Filters")
    warehouses = sorted(df["category"].dropna().unique())
    selected_warehouse = st.selectbox(
        "Select Warehouse",
        options=["All Warehouses"] + list(warehouses)
    )
    st.success("✅ Data is cached\nFilter changes are instant")
    st.caption("Coursework 2 – Phase 3.3")

# Filter
if selected_warehouse == "All Warehouses":
    filtered = df.copy()
else:
    filtered = df[df["category"] == selected_warehouse].copy()

# KPI cards
st.subheader("📊 Key Performance Indicators")
col1, col2, col3 = st.columns(3)
col1.metric("Total Records", f"{len(filtered):,}")
col2.metric("Average Stock Level", f"{filtered['primary_metric'].mean():.1f} units")
col3.metric("Average Fulfilment Time", f"{filtered['secondary_metric'].mean():.1f} seconds")

st.write("")

# Colourful distribution chart
st.subheader("⏱️ Distribution of Order Fulfilment Time")
st.caption("secondary_metric – Order_Fulfillment_Time_sec (seconds)")

if not filtered.empty:
    fig = px.histogram(
        filtered,
        x="secondary_metric",
        nbins=20,
        title="Fulfilment Time Distribution",
        labels={"secondary_metric": "Fulfilment Time (seconds)", "count": "Number of Records"},
        color_discrete_sequence=["#1976d2"]
    )
    fig.update_layout(
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        title_font_size=18,
        title_font_color="#0d47a1"
    )
    st.plotly_chart(fig, use_container_width=True)
else:
    st.warning("No data for the selected warehouse.")

st.write("")

# Lowest-stock table with colour
st.subheader("🔻 10 Lowest-Stock Products / Locations")
st.caption("Ranked by Current_Stock_Level (primary_metric) in stock units")

if not filtered.empty:
    lowest = (
        filtered.nsmallest(10, "primary_metric")
        [["product_id", "category", "primary_metric", "secondary_metric", "target_label"]]
        .rename(columns={
            "product_id": "Product ID",
            "category": "Warehouse",
            "primary_metric": "Current Stock Level (units)",
            "secondary_metric": "Fulfilment Time (seconds)",
            "target_label": "Target Label"
        })
        .reset_index(drop=True)
    )
    st.dataframe(
        lowest,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Current Stock Level (units)": st.column_config.NumberColumn(format="%.0f units"),
            "Fulfilment Time (seconds)": st.column_config.NumberColumn(format="%.0f s")
        }
    )
else:
    st.info("No records to display.")
