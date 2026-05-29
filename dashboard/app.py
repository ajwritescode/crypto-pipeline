import streamlit as st
import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime

DB_PATH = "C:/Abhijeet/Projects/Crypto Pipeline/data/crypto.duckdb"

st.set_page_config(
    page_title="Crypto Pipeline Dashboard",
    page_icon="₿",
    layout="wide"
)

def load_data():
    conn = duckdb.connect(DB_PATH, read_only=True)
    price_summary = conn.execute("SELECT * FROM price_summary").df()
    volatility = conn.execute("SELECT * FROM volatility").df()
    raw = conn.execute("SELECT * FROM raw_prices ORDER BY timestamp").df()
    conn.close()
    return price_summary, volatility, raw

def format_large_number(n):
    if n >= 1_000_000_000:
        return f"${n/1_000_000_000:.2f}B"
    elif n >= 1_000_000:
        return f"${n/1_000_000:.2f}M"
    return f"${n:,.2f}"

st.title("₿ Crypto Market Pipeline Dashboard")
st.caption(f"Powered by CoinGecko → Kafka → DuckDB → dbt | Last refreshed: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

try:
    price_summary, volatility, raw = load_data()

    st.subheader("Latest Prices")
    cols = st.columns(5)
    top5 = price_summary.nlargest(5, "market_cap_usd")
    for i, (_, row) in enumerate(top5.iterrows()):
        arrow = "▲" if row["trend"] == "up" else "▼"
        color = "green" if row["trend"] == "up" else "red"
        cols[i].metric(
            label=row["coin_id"].upper(),
            value=f"${row['price_usd']:,.4f}",
            delta=f"{row['price_change_24h_pct']:.2f}%"
        )

    st.divider()

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("24h Price Change %")
        df_sorted = price_summary.sort_values("price_change_24h_pct")
        colors = ["#ef4444" if x < 0 else "#22c55e" for x in df_sorted["price_change_24h_pct"]]
        fig1 = go.Figure(go.Bar(
            x=df_sorted["price_change_24h_pct"],
            y=df_sorted["coin_id"],
            orientation="h",
            marker_color=colors
        ))
        fig1.update_layout(
            xaxis_title="% Change",
            yaxis_title="",
            height=400,
            margin=dict(l=10, r=10, t=10, b=10)
        )
        st.plotly_chart(fig1, use_container_width=True)

    with col2:
        st.subheader("Market Cap Leaderboard")
        df_cap = price_summary.sort_values("market_cap_usd", ascending=True)
        fig2 = px.bar(
            df_cap,
            x="market_cap_usd",
            y="coin_id",
            orientation="h",
            color="market_cap_usd",
            color_continuous_scale="Blues"
        )
        fig2.update_layout(
            xaxis_title="Market Cap (USD)",
            yaxis_title="",
            height=400,
            margin=dict(l=10, r=10, t=10, b=10),
            coloraxis_showscale=False
        )
        st.plotly_chart(fig2, use_container_width=True)

    st.divider()

    col3, col4 = st.columns(2)

    with col3:
        st.subheader("Price Volatility (Std Dev)")
        fig3 = px.bar(
            volatility.sort_values("price_stddev", ascending=False),
            x="coin_id",
            y="price_stddev",
            color="price_stddev",
            color_continuous_scale="Reds"
        )
        fig3.update_layout(
            xaxis_title="",
            yaxis_title="Std Dev",
            height=350,
            margin=dict(l=10, r=10, t=10, b=10),
            coloraxis_showscale=False
        )
        st.plotly_chart(fig3, use_container_width=True)

    with col4:
        st.subheader("Price Over Time")
        coin_options = raw["coin_id"].unique().tolist()
        selected_coin = st.selectbox("Select coin", sorted(coin_options))
        df_coin = raw[raw["coin_id"] == selected_coin]
        fig4 = px.line(
            df_coin,
            x="timestamp",
            y="price_usd",
            markers=True
        )
        fig4.update_layout(
            xaxis_title="Time",
            yaxis_title="Price (USD)",
            height=350,
            margin=dict(l=10, r=10, t=10, b=10)
        )
        st.plotly_chart(fig4, use_container_width=True)

    st.divider()

    st.subheader("Full Price Summary Table")
    display_df = price_summary.copy()
    display_df["price_usd"] = display_df["price_usd"].apply(lambda x: f"${x:,.4f}")
    display_df["market_cap_usd"] = display_df["market_cap_usd"].apply(format_large_number)
    display_df["volume_24h_usd"] = display_df["volume_24h_usd"].apply(format_large_number)
    display_df["price_change_24h_pct"] = display_df["price_change_24h_pct"].apply(lambda x: f"{x:.2f}%")
    st.dataframe(display_df, use_container_width=True)

    st.caption("Auto-refreshing every 60 seconds")
    st.markdown(
        '<meta http-equiv="refresh" content="60">',
        unsafe_allow_html=True
    )

except Exception as e:
    st.error(f"Error loading data: {e}")
    st.info("Make sure the pipeline has run at least once and DuckDB contains data.")