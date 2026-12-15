"""Read-only monitor for the Gold predictions replicated to PostgreSQL."""

from datetime import datetime, timezone
from html import escape
import logging
import math
import os
from pathlib import Path

import pandas as pd
import psycopg
import streamlit as st

REFRESH = float(os.getenv("DASHBOARD_REFRESH_SECONDS", "1"))
LIMIT = 50
st.set_page_config(page_title="Giám sát dự đoán gian lận", page_icon=":material/shield:", layout="wide")
if not math.isfinite(REFRESH) or REFRESH <= 0:
    st.error("DASHBOARD_REFRESH_SECONDS phải là số dương.")
    st.stop()

st.html(f"<style>{Path(__file__).with_name('styles.css').read_text(encoding='utf-8')}</style>")
st.html("""
<div class="monitor-masthead">
  <div class="monitor-brand">
    <span>Random Forest <span class="model-code">B11</span></span>
  </div>
  <span class="monitor-context">Giám sát giao dịch</span>
</div>
<div class="monitor-title">
  <h1>Giám sát dự đoán gian lận</h1>
  <p>Theo dõi kết quả dự đoán và các giao dịch cần kiểm tra</p>
</div>
""")


def choose(label, key, options, column):
    # Keep a separate value across transient failures when widgets disappear.
    last = st.session_state.get(key)
    index = options.index(last) if last in options else 0
    value = column.selectbox(label, options, index=index, key="filter_" + key)
    st.session_state[key] = value
    return value


def transaction_table(conn, selection, alerts=False):
    clause = "AND predicted_label = 1" if alerts else ""
    result = conn.execute(f"""
        SELECT transaction_id, transaction_time, amount, fraud_probability * 100,
               threshold * 100, predicted_at, inference_mode, predicted_label
        FROM predictions WHERE run_id = %s AND model_version = %s {clause}
        ORDER BY predicted_at DESC, transaction_time DESC, transaction_id DESC LIMIT %s
    """, (*selection, LIMIT))
    return pd.DataFrame(result.fetchall(), columns=[
        "ID giao dịch", "Thời gian giao dịch", "Số tiền", "Xác suất gian lận",
        "Ngưỡng", "Thời gian dự đoán", "Chế độ", "Nhãn"])


def show_table(data, alerts=False):
    title = "Cảnh báo nghi ngờ gian lận" if alerts else "Giao dịch gần đây"
    subtitle = f"{len(data)} dự đoán mới nhất" if len(data) else ""
    section = "01" if alerts else "02"
    st.html(f'<div class="table-title"><div class="section-label">'
            f'<span class="section-number">{section}</span><h2>{title}</h2></div>'
            f'<span class="table-meta">{subtitle}</span></div>')
    if data.empty:
        st.info("Không có cảnh báo trong phiên này." if alerts else "Phiên này chưa có dự đoán.")
        return
    if alerts:
        data = data.drop(columns="Nhãn")
    else:
        data = data.copy()
        data["Nhãn"] = data["Nhãn"].map({0: "Hợp lệ", 1: "Nghi ngờ"})
    for name in ("Thời gian giao dịch", "Thời gian dự đoán"):
        data[name] = data[name].dt.tz_convert("UTC").dt.strftime("%Y-%m-%d %H:%M:%S")
    # Whole rows fit below the header. Stable keys retain each table's state on refresh.
    row_count = min(len(data), 8 if alerts else 6)
    styled = data.style.set_properties(**{"color": "#252a30", "background-color": "#ffffff"})
    styled = styled.set_properties(subset=["ID giao dịch"], **{"font-weight": "500"})
    if alerts:
        styled = styled.set_properties(subset=["Xác suất gian lận"], **{"color": "#99511c"})
    st.dataframe(styled, hide_index=True, width="stretch", height=40*(row_count+1)+4,
                 row_height=40, key="flagged_table" if alerts else "recent_table",
                 column_config={
                     "Số tiền": st.column_config.NumberColumn(format="%.2f"),
                     "Xác suất gian lận": st.column_config.ProgressColumn(
                         min_value=0, max_value=100, format="%.2f%%", width="medium"),
                     "Ngưỡng": st.column_config.NumberColumn(format="%.2f%%"),
                 })


@st.fragment(run_every=REFRESH)
def monitor():
    try:
        with psycopg.connect(connect_timeout=3, options="-c timezone=UTC") as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            runs = [r[0] for r in conn.execute("""
                SELECT run_id FROM prediction_totals GROUP BY run_id
                ORDER BY max(latest) DESC, run_id LIMIT 200
            """)]
            if not runs:
                st.info("Chưa có dự đoán. Bảng sẽ tự cập nhật sau lần đồng bộ đầu tiên.")
                return
            with st.container(key="filters"):
                left, right = st.columns([2, 1], gap="medium")
                run = choose("Phiên chạy · run_id", "run", runs, left)
                models = [r[0] for r in conn.execute("""
                    SELECT model_version FROM prediction_totals WHERE run_id = %s
                    GROUP BY model_version ORDER BY max(latest) DESC, model_version LIMIT 100
                """, (run,))]
                model = choose("Phiên bản mô hình", "model", models, right)
            selection = (run, model)
            scored, alerts, modes, latency = conn.execute("""
                SELECT sum(scored), sum(alerts), string_agg(inference_mode, ' + ' ORDER BY inference_mode),
                       sum(latency_sum) FILTER (WHERE inference_mode='streaming') /
                       nullif(sum(latency_count) FILTER (WHERE inference_mode='streaming'),0)
                FROM prediction_totals WHERE run_id=%s AND model_version=%s
            """, selection).fetchone()
            if not scored:
                st.info("Phiên này chưa có dự đoán.")
                return
            recent = transaction_table(conn, selection)
            flagged = transaction_table(conn, selection, alerts=True)
    except psycopg.Error:
        logging.exception("PostgreSQL dashboard query failed")
        st.warning("Tạm thời không đọc được PostgreSQL. Bảng sẽ tự kết nối lại.")
        return

    now = datetime.now(timezone.utc).strftime("%H:%M:%S")
    st.html(f'<div class="status"><span class="status-mode"><span class="status-dot" '
            f'aria-hidden="true"></span>{escape(modes or "")}</span>'
            f'<span>Cập nhật {now} UTC</span><span>Tự làm mới mỗi {REFRESH:g} giây</span>'
            '<span class="timezone-note">Thời gian hiển thị theo UTC</span></div>')
    cards = [("scored", "Giao dịch đã dự đoán", f"{scored:,}"),
             ("alerts", "Dự đoán nghi ngờ gian lận", f"{alerts:,}"),
             ("rate", "Tỷ lệ dự đoán gian lận", f"{alerts/scored:.3%}")]
    if latency is not None and math.isfinite(latency) and latency >= 0:
        cards.append(("latency", "Độ trễ streaming trung bình", f"{latency:,.1f} ms"))
    with st.container(key="summary"):
        for column, (key, label, value) in zip(st.columns([1.4] + [1] * (len(cards)-1)), cards):
            with column.container(key=key):
                st.metric(label, value, border=False)
    show_table(flagged, alerts=True)
    show_table(recent)


monitor()
