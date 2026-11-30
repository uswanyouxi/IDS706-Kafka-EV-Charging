import altair as alt
import psycopg
import streamlit as st

from dashboard.data import load_snapshot

st.set_page_config(page_title="Campus EV Charging Live Monitor", page_icon="⚡", layout="wide")
st.markdown("""
<style>
.block-container {max-width: 1480px; padding-top: 1.7rem; padding-bottom: 2rem;}
[data-testid="stMetric"] {background: white; border: 1px solid #dce5ef;
    border-radius: 12px; padding: 1rem 1.1rem;}
[data-testid="stMetricValue"] {font-size: 1.7rem;}
h1 {letter-spacing: -0.035em;}
</style>
""", unsafe_allow_html=True)
st.caption("CAMPUS OPERATIONS  /  SIMULATED LIVE TELEMETRY")
st.title("Campus EV Charging Live Monitor")
st.write("Three fictional campus stations. Six ports. A live view of charging activity.")
st.sidebar.header("Monitor settings")
history = st.sidebar.select_slider("Minute-chart history", options=[15, 30, 60, 180], value=60, format_func=lambda value: f"{value} minutes")
st.sidebar.caption("SIMULATED DATA · All dates and times are UTC. Power is measured in kW.")
st.sidebar.caption("Current means the latest event per station and port, no older than 30 seconds. Stale ports are excluded from current charging and power totals.")
st.sidebar.caption("Live cards, charts, and recent events refresh every 2 seconds while this page is open.")


@st.fragment(run_every="2s")
def live_section():
    st.session_state["refresh_count"] = st.session_state.get("refresh_count", 0) + 1
    try:
        data = load_snapshot(history_minutes=history, stale_seconds=30)
    except psycopg.Error:
        st.warning("Database temporarily unavailable. Retrying automatically every 2 seconds.")
        for column, label in zip(st.columns(4), ["Total stored events", "Currently charging ports", "Current total power (kW)", "Latest event time (UTC)"]):
            column.metric(label, "—")
        st.caption("Live data is unavailable; no current readings are being presented.")
        return
    latest = data["latest_event_time"]
    cols = st.columns(4)
    cols[0].metric("Total stored events", f"{data['total_events']:,}")
    cols[1].metric("Currently charging ports", data["charging_ports"])
    cols[2].metric("Current total power (kW)", f"{data['total_power_kw']:.2f}")
    cols[3].metric("Latest event time (UTC)", latest.strftime("%H:%M:%S") if latest else "—")
    st.caption(
        f"Snapshot: {data['observed_at'].strftime('%Y-%m-%d %H:%M:%S')} UTC · "
        f"Refresh #{st.session_state['refresh_count']} · {data['stale_ports']} stale ports · "
        "Current readings ≤30 seconds old"
    )
    if data["total_events"] == 0:
        st.info("Waiting for the first simulated telemetry event. This view will update automatically.")

    st.subheader("Per-station minute-average sampled power")
    st.caption("Persisted station_minute_metrics · Includes idle samples at 0 kW · The current minute is partial")
    minutes = data["minutes"]
    if minutes.empty:
        st.info("No persisted minute metrics in this time window yet.")
    else:
        chart = alt.Chart(minutes).mark_line(point=True, strokeWidth=2.5).encode(
            x=alt.X("minute_start:T", title="Event-time minute (UTC)", scale=alt.Scale(type="utc"), axis=alt.Axis(format="%H:%M")),
            y=alt.Y("avg_sample_power_kw:Q", title="Average sampled power (kW)", scale=alt.Scale(zero=True)),
            color=alt.Color("station_id:N", title="Station", scale=alt.Scale(range=["#0d9488", "#3b82f6", "#c26c28"])),
            tooltip=["station_id:N", "minute_utc:N", alt.Tooltip("avg_sample_power_kw:Q", format=".3f"), "sample_count:Q"],
        ).properties(height=260)
        st.altair_chart(chart, use_container_width=True, key="minute_power_chart")

    left, right = st.columns(2)
    with left:
        st.subheader("Current port status by station")
        st.caption("Latest event for each port · Stale readings are shown explicitly")
        ports = data["ports"]
        if ports.empty:
            st.info("No port readings yet.")
        else:
            base = alt.Chart(ports).encode(
                x=alt.X("port_label:N", title="Port", sort=["Port 1", "Port 2"]),
                y=alt.Y("station_id:N", title="Station"),
            )
            blocks = base.mark_rect(cornerRadius=5, stroke="#f5f7fb", strokeWidth=5).encode(
                color=alt.Color("display_status:N", title="Status", scale=alt.Scale(domain=["charging", "idle", "stale"], range=["#0d9488", "#3b82f6", "#b77713"])),
                tooltip=["station_id:N", "port_id:N", "display_status:N", alt.Tooltip("power_kw:Q", title="Last power (kW)", format=".3f")],
            )
            labels = base.mark_text(color="white", fontSize=15, fontWeight="bold").encode(text="display_status:N")
            st.altair_chart((blocks + labels).properties(height=225), use_container_width=True, key="port_status_chart")
    with right:
        st.subheader("Current total power by zone")
        st.caption("Sum of non-stale latest port readings · kW")
        zones = data["zones"]
        if zones.empty:
            st.info("No zone readings yet.")
        else:
            max_power = max(1.0, float(zones["power_kw"].max()) * 1.25)
            base = alt.Chart(zones).encode(
                y=alt.Y("zone:N", title="Zone"),
                x=alt.X("power_kw:Q", title="Current power (kW)", scale=alt.Scale(domain=[0, max_power])),
            )
            bars = base.mark_bar(color="#0d9488", cornerRadiusEnd=5, size=30)
            labels = base.mark_text(align="left", dx=6, color="#172c42").encode(text=alt.Text("power_kw:Q", format=".2f"))
            st.altair_chart((bars + labels).properties(height=225), use_container_width=True, key="zone_power_chart")

    st.subheader("Recent raw events")
    st.caption("Newest 20 records from ev_events · Event IDs identify individual simulated samples · Timestamps are UTC; power is kW")
    if data["recent"].empty:
        st.info("No raw events stored yet.")
    else:
        recent = data["recent"].copy()
        recent["event_time"] = recent["event_time"].map(lambda stamp: stamp.strftime("%Y-%m-%d %H:%M:%S UTC"))
        st.dataframe(recent, hide_index=True, use_container_width=True, height=300)


live_section()
