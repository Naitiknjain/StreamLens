"""
StreamLens — Analytics Dashboard (Streamlit).

    streamlit run dashboard/app.py

Reads the StreamLens PostgreSQL database (tables + the materialized views
refreshed by the Airflow `refresh_analytics` task).  Query results are cached
for 5 minutes; "Refresh data" clears the cache immediately.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd  # noqa: E402
import plotly.express as px  # noqa: E402
import streamlit as st  # noqa: E402

from dashboard import data as db  # noqa: E402

# ── Visual system (validated reference palette — see docs/architecture.md) ──
BLUE = "#2a78d6"                                            # single-series marks
ORDINAL = ["#86b6ef", "#5598e7", "#2a78d6", "#1c5cab", "#104281"]   # ordered bands
STATUS = {"In Stock": "#0ca30c", "Low Stock": "#fab219", "Out of Stock": "#d03b3b"}
INK, INK2, MUTED, GRID, AXIS = "#0b0b0b", "#52514e", "#898781", "#e1e0d9", "#c3c2b7"
RATING_ORDER = ["Poor", "Average", "Good", "Excellent"]
AGE_ORDER = ["18-24", "25-34", "35-44", "45-54", "55+"]

st.set_page_config(page_title="StreamLens", page_icon="📊", layout="wide")
st.markdown("""
<style>
  .block-container { padding-top: 2rem; }
  [data-testid="stMetricValue"] { font-size: 1.6rem; }
  .sl-sub { color: #52514e; margin-top: -0.6rem; }
</style>""", unsafe_allow_html=True)


def money(value: float) -> str:
    value = float(value or 0)
    for size, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(value) >= size:
            return f"${value / size:,.2f}{suffix}"
    return f"${value:,.2f}"


def style(fig, height: int = 380):
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=24, t=56, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family='system-ui, -apple-system, "Segoe UI", sans-serif', color=INK2, size=13),
        title=dict(font=dict(size=15, color=INK), x=0, xanchor="left"),
        hoverlabel=dict(bgcolor="white", font_size=12, font_color=INK),
        bargap=0.3,
        barcornerradius=4,
        legend=dict(orientation="h", yanchor="bottom", y=1.0, xanchor="right", x=1, title=None),
    )
    fig.update_xaxes(gridcolor=GRID, linecolor=AXIS, zeroline=False, tickfont=dict(color=MUTED))
    fig.update_yaxes(gridcolor=GRID, linecolor=AXIS, zeroline=False, tickfont=dict(color=MUTED))
    return fig


# ── Cached data access ───────────────────────────────────────────────────────

@st.cache_data(ttl=300, show_spinner=False)
def cached(name: str, *args):
    return getattr(db, name)(*args)


def filters_dict(cats, statuses, bands) -> dict:
    return {"categories": list(cats), "stock_statuses": list(statuses), "rating_bands": list(bands)}


# ── Header ───────────────────────────────────────────────────────────────────

head_left, head_right = st.columns([5, 1])
with head_left:
    st.title("StreamLens — E-commerce Analytics")
    st.markdown('<p class="sl-sub">Mini Data Platform · DummyJSON API → Airflow ETL → '
                'PostgreSQL → this dashboard</p>', unsafe_allow_html=True)
with head_right:
    st.write("")
    if st.button("⟳ Refresh data", width="stretch"):
        st.cache_data.clear()
        st.rerun()

try:
    options = cached("filter_options")
    runs = cached("run_history", 50)
except Exception as exc:                                    # DB down / not configured
    st.error(f"Cannot reach the StreamLens database: {exc}")
    st.info("Check the DB_* settings in .env and that PostgreSQL is running.")
    st.stop()

if not options["categories"]:
    st.warning("The database has no data yet. Run the pipeline first "
               "(trigger the `streamlens_pipeline` DAG, or `python -m etl.etl_pipeline`).")
    st.stop()

successful = runs[runs["status"] == "success"]
if not runs.empty:
    latest = runs.iloc[0]
    last_ok = successful.iloc[0] if not successful.empty else None
    status_icon = {"success": "✅", "failed": "❌", "running": "⏳"}.get(latest["status"], "•")
    fresh = (f"Last successful load: **{last_ok['completed_at']:%Y-%m-%d %H:%M} UTC** "
             f"(raw batch `{last_ok['raw_batch']}`)" if last_ok is not None else "No successful load yet")
    st.caption(f"{status_icon} Latest pipeline run `{latest['run_id']}` — **{latest['status']}** · {fresh}")

# ── Sidebar filters ──────────────────────────────────────────────────────────

with st.sidebar:
    st.header("Filters")
    st.caption("Apply to product, category and customer revenue views. Empty = all.")
    picked_cats = st.multiselect("Category", list(options["categories"]), placeholder="All categories")
    picked_status = st.multiselect("Stock status", options["stock_statuses"], placeholder="All")
    picked_bands = st.multiselect("Rating band",
                                  [b for b in RATING_ORDER if b in options["rating_bands"]],
                                  placeholder="All")
    st.divider()
    st.caption("Source data is the DummyJSON **demo** dataset. Carts are used as orders; "
               "the source provides no order dates, so the dashboard shows no sales-over-time "
               "trends — the only time axis is pipeline run history.")

cats = [options["categories"][c] for c in picked_cats] or list(options["categories"].values())
filters = filters_dict(cats, picked_status or options["stock_statuses"],
                       picked_bands or options["rating_bands"])
filtered = bool(picked_cats or picked_status or picked_bands)


def fdict() -> dict:
    return dict(filters)


kpi = cached("sales_kpis", fdict())
products = cached("product_sales", fdict())

# ── KPI row ──────────────────────────────────────────────────────────────────

k = st.columns(7)
k[0].metric("Net revenue", money(kpi["net_revenue"]), border=True,
            help=f"After discounts. Gross {money(kpi['gross_revenue'])}; "
                 f"discounts {money(kpi['gross_revenue'] - kpi['net_revenue'])}.")
k[1].metric("Orders", f"{int(kpi['orders']):,}", border=True,
            help="DummyJSON carts containing at least one matching product.")
k[2].metric("Customers", f"{int(kpi['customers']):,}", border=True)
aov = kpi["net_revenue"] / kpi["orders"] if kpi["orders"] else 0
k[3].metric("Revenue / order" if filtered else "Avg order value", money(aov), border=True,
            help="Net revenue ÷ orders" + (" (matching lines only)" if filtered else ""))
k[4].metric("Units sold", f"{int(kpi['units_sold']):,}", border=True)
k[5].metric("Products", f"{int(kpi['products']):,}", border=True)
k[6].metric("Stock alerts", f"{int(kpi['stock_alerts']):,}", border=True,
            help="Products that are low on stock or out of stock.")

if products.empty:
    st.warning("No products match the selected filters.")
    st.stop()

tab_sales, tab_products, tab_customers, tab_pipeline = st.tabs(
    ["Sales", "Products & stock", "Customers & orders", "Pipeline & data quality"])

# ── Sales ────────────────────────────────────────────────────────────────────

with tab_sales:
    by_cat = (products.groupby("category_name", as_index=False)
              .agg(net_revenue=("net_revenue", "sum"), gross_revenue=("gross_revenue", "sum"),
                   discount_given=("discount_given", "sum"), units_sold=("units_sold", "sum"),
                   products=("product_id", "count"), avg_discount=("discount_percentage", "mean")))
    for col in ("net_revenue", "gross_revenue", "discount_given", "avg_discount"):
        by_cat[col] = by_cat[col].astype(float)

    left, right = st.columns(2)
    with left:
        d = by_cat.sort_values("net_revenue")
        fig = px.bar(d, x="net_revenue", y="category_name", orientation="h",
                     title="Net revenue by category", custom_data=["units_sold", "products"])
        fig.update_traces(marker_color=BLUE, hovertemplate="<b>%{y}</b><br>Net revenue $%{x:,.2f}"
                          "<br>Units sold %{customdata[0]:,}<br>Products %{customdata[1]}<extra></extra>")
        fig.update_layout(xaxis_title="Net revenue (USD)", yaxis_title=None)
        st.plotly_chart(style(fig, max(380, 26 * len(d) + 90)), width="stretch")
    with right:
        top = products.sort_values("net_revenue", ascending=False).head(10).sort_values("net_revenue")
        top["net_revenue"] = top["net_revenue"].astype(float)
        fig = px.bar(top, x="net_revenue", y="title", orientation="h",
                     title="Top 10 products by net revenue",
                     custom_data=["category_name", "units_sold", "orders_count"])
        fig.update_traces(marker_color=BLUE, hovertemplate="<b>%{y}</b><br>%{customdata[0]}<br>"
                          "Net revenue $%{x:,.2f}<br>Units sold %{customdata[1]:,}"
                          "<br>Orders %{customdata[2]}<extra></extra>")
        fig.update_layout(xaxis_title="Net revenue (USD)", yaxis_title=None)
        st.plotly_chart(style(fig, 420), width="stretch")

        d = by_cat.sort_values("discount_given", ascending=False).head(10).sort_values("discount_given")
        fig = px.bar(d, x="discount_given", y="category_name", orientation="h",
                     title="Discounts given away — top 10 categories", custom_data=["avg_discount"])
        fig.update_traces(marker_color=BLUE, hovertemplate="<b>%{y}</b><br>Discount $%{x:,.2f}"
                          "<br>Avg list discount %{customdata[0]:.1f}%<extra></extra>")
        fig.update_layout(xaxis_title="Discount amount (USD)", yaxis_title=None)
        st.plotly_chart(style(fig, 400), width="stretch")

# ── Products & stock ─────────────────────────────────────────────────────────

with tab_products:
    left, right = st.columns(2)
    with left:
        fig = px.histogram(products.assign(rating=products["rating"].astype(float)), x="rating",
                           nbins=25, title="Product rating distribution")
        fig.update_traces(marker_color=BLUE, hovertemplate="Rating %{x}<br>%{y} products<extra></extra>")
        fig.update_layout(xaxis_title="Rating (0–5)", yaxis_title="Products")
        st.plotly_chart(style(fig), width="stretch")
    with right:
        band = (products.groupby("rating_band", as_index=False)
                .agg(products=("product_id", "count"), units=("units_sold", "sum")))
        band["avg_units"] = (band["units"] / band["products"]).round(1)
        band["rating_band"] = pd.Categorical(band["rating_band"], RATING_ORDER, ordered=True)
        band = band.sort_values("rating_band")
        fig = px.bar(band, x="rating_band", y="avg_units", color="rating_band",
                     color_discrete_sequence=ORDINAL[1:], title="Average units sold per product, by rating band",
                     custom_data=["products"])
        fig.update_traces(hovertemplate="<b>%{x}</b><br>%{y} units per product"
                          "<br>%{customdata[0]} products<extra></extra>")
        fig.update_layout(showlegend=False, xaxis_title=None, yaxis_title="Units sold per product")
        st.plotly_chart(style(fig), width="stretch")

    stock = (products.groupby(["category_name", "stock_status"], as_index=False)
             .agg(products=("product_id", "count")))
    order = (stock.groupby("category_name")["products"].sum().sort_values().index.tolist())
    fig = px.bar(stock, x="products", y="category_name", color="stock_status", orientation="h",
                 color_discrete_map=STATUS, title="Stock status by category",
                 category_orders={"category_name": order[::-1],
                                  "stock_status": ["In Stock", "Low Stock", "Out of Stock"]})
    fig.update_traces(marker_line_color="#fcfcfb", marker_line_width=2,
                      hovertemplate="<b>%{y}</b><br>%{fullData.name}: %{x} products<extra></extra>")
    fig.update_layout(xaxis_title="Products", yaxis_title=None, barmode="stack")
    st.plotly_chart(style(fig, max(380, 24 * len(order) + 110)), width="stretch")

    alerts = products[products["stock_status"] != "In Stock"].sort_values("stock")
    st.subheader(f"Stock alerts ({len(alerts)})")
    icon = {"Low Stock": "🟡 Low Stock", "Out of Stock": "🔴 Out of Stock"}
    st.dataframe(
        alerts.assign(stock_status=alerts["stock_status"].map(icon))[
            ["title", "category_name", "brand", "stock", "stock_status", "final_price", "units_sold"]],
        hide_index=True, width="stretch",
        column_config={
            "title": "Product", "category_name": "Category", "brand": "Brand", "stock": "Stock",
            "stock_status": "Status", "units_sold": "Units sold (all orders)",
            "final_price": st.column_config.NumberColumn("Price after discount", format="$%.2f"),
        },
    )

# ── Customers & orders ───────────────────────────────────────────────────────

with tab_customers:
    left, right = st.columns(2)
    with left:
        age = cached("revenue_by_customer_group", fdict(), "age_group")
        age["net_revenue"] = age["net_revenue"].astype(float)
        age["grp"] = pd.Categorical(age["grp"], AGE_ORDER, ordered=True)
        age = age.sort_values("grp")
        fig = px.bar(age, x="grp", y="net_revenue", color="grp", color_discrete_sequence=ORDINAL,
                     title="Net revenue by customer age group", custom_data=["customers", "orders"])
        fig.update_traces(hovertemplate="<b>%{x}</b><br>$%{y:,.2f}<br>%{customdata[0]} customers"
                          "<br>%{customdata[1]} orders<extra></extra>")
        fig.update_layout(showlegend=False, xaxis_title="Age group", yaxis_title="Net revenue (USD)")
        st.plotly_chart(style(fig), width="stretch")

        gender = cached("revenue_by_customer_group", fdict(), "gender")
        g = st.columns(max(len(gender), 1))
        for col, (_, row) in zip(g, gender.iterrows()):
            col.metric(f"Revenue from {row['grp'].lower()} customers", money(row["net_revenue"]),
                       border=True)
            col.caption(f"{int(row['customers'])} customers · {int(row['orders'])} orders")
    with right:
        states = cached("revenue_by_state", fdict(), 10)
        states["net_revenue"] = states["net_revenue"].astype(float)
        fig = px.bar(states.sort_values("net_revenue"), x="net_revenue", y="state", orientation="h",
                     title="Top 10 customer states by net revenue", custom_data=["orders"])
        fig.update_traces(marker_color=BLUE, hovertemplate="<b>%{y}</b><br>$%{x:,.2f}"
                          "<br>%{customdata[0]} orders<extra></extra>")
        fig.update_layout(xaxis_title="Net revenue (USD)", yaxis_title=None)
        st.plotly_chart(style(fig, 470), width="stretch")

    orders = cached("orders_overview")
    orders["net_amount"] = orders["net_amount"].astype(float)
    bands = pd.cut(orders["net_amount"], [0, 100, 1_000, 10_000, 50_000, float("inf")],
                   labels=["< $100", "$100–1K", "$1K–10K", "$10K–50K", "≥ $50K"])
    size = bands.value_counts().reindex(bands.cat.categories).rename_axis("band").reset_index(name="orders")
    fig = px.bar(size, x="band", y="orders", color="band", color_discrete_sequence=ORDINAL,
                 title="Orders by order value (all orders, unfiltered)")
    fig.update_traces(hovertemplate="<b>%{x}</b><br>%{y} orders<extra></extra>")
    fig.update_layout(showlegend=False, xaxis_title="Order value after discounts", yaxis_title="Orders")
    st.plotly_chart(style(fig, 340), width="stretch")

    st.subheader("Largest orders")
    st.dataframe(
        orders.sort_values("net_amount", ascending=False).head(15),
        hide_index=True, width="stretch",
        column_config={
            "order_id": "Order (cart) id", "customer": "Customer", "total_products": "Products",
            "total_quantity": "Units",
            "gross_amount": st.column_config.NumberColumn("Gross", format="$%.2f"),
            "net_amount": st.column_config.NumberColumn("Net", format="$%.2f"),
            "discount_amount": st.column_config.NumberColumn("Discount", format="$%.2f"),
            "discount_rate": st.column_config.NumberColumn("Discount %", format="%.2f%%"),
        },
    )

# ── Pipeline & data quality ──────────────────────────────────────────────────

with tab_pipeline:
    if runs.empty:
        st.info("No pipeline runs recorded yet.")
        st.stop()

    run_id = st.selectbox("Pipeline run", runs["run_id"].tolist(), index=0)
    run = runs[runs["run_id"] == run_id].iloc[0]
    dq = cached("dq_results", run_id)
    extracted = int(run["total_extracted"] or 0)
    valid = int(run["total_valid"] or 0)

    m = st.columns(6)
    m[0].metric("Status", {"success": "✅ Success", "failed": "❌ Failed",
                           "running": "⏳ Running"}.get(run["status"], run["status"]), border=True)
    m[1].metric("Records extracted", f"{extracted:,}", border=True)
    m[2].metric("Valid", f"{valid:,}", border=True)
    m[3].metric("Rejected", f"{int(run['total_rejected'] or 0):,}", border=True)
    m[4].metric("Data quality score", f"{valid / extracted:.1%}" if extracted else "—", border=True,
                help="Share of extracted records that passed validation in this run.")
    passed = int((dq["status"] == "pass").sum()) if not dq.empty else 0
    m[5].metric("DQ checks passed", f"{passed}/{len(dq)}" if len(dq) else "—", border=True,
                help="Post-load data-quality checks (critical + warning).")
    if run["error_message"]:
        st.error(f"Run error: {run['error_message']}")

    left, right = st.columns([3, 2])
    with left:
        hist = runs.sort_values("started_at").tail(20).copy()
        # one bar per run: the label must be unique even for runs started in the same minute
        hist["label"] = hist["started_at"].dt.strftime("%m-%d %H:%M:%S")
        long = hist.melt(id_vars=["label", "run_id", "status"], value_vars=["total_valid", "total_rejected"],
                         var_name="kind", value_name="records")
        long["kind"] = long["kind"].map({"total_valid": "Valid", "total_rejected": "Rejected"})
        fig = px.bar(long, x="label", y="records", color="kind", barmode="stack",
                     color_discrete_map={"Valid": BLUE, "Rejected": "#d03b3b"},
                     title="Records per pipeline run (last 20 runs)", custom_data=["run_id", "status"])
        fig.update_traces(marker_line_color="#fcfcfb", marker_line_width=1,
                          hovertemplate="<b>%{customdata[0]}</b><br>%{fullData.name}: %{y:,}"
                          "<br>Status: %{customdata[1]}<extra></extra>")
        fig.update_layout(xaxis_title="Run start (UTC)", yaxis_title="Records", xaxis_type="category")
        st.plotly_chart(style(fig), width="stretch")
    with right:
        st.markdown("**Post-load data-quality checks**")
        if dq.empty:
            st.info("No data-quality results for this run (it may have failed before that step).")
        else:
            def status_label(r):
                if r["status"] == "pass":
                    return "✅ pass"
                return "❌ FAIL" if r["severity"] == "critical" else "⚠️ warning"
            st.dataframe(
                dq.assign(result=dq.apply(status_label, axis=1))[["result", "check_name", "observed_value", "details"]],
                hide_index=True, width="stretch", height=380,
                column_config={"result": "Result", "check_name": "Check",
                               "observed_value": "Observed", "details": "Rule"},
            )

    reasons = cached("rejection_reasons", run_id)
    st.markdown("**Rejected records**")
    if reasons.empty:
        st.success("No records were rejected in this run.")
    else:
        rl, rr = st.columns([2, 3])
        with rl:
            agg = reasons.groupby("reason", as_index=False)["records"].sum().sort_values("records")
            fig = px.bar(agg, x="records", y="reason", orientation="h", title="Rejection reasons")
            fig.update_traces(marker_color=BLUE, hovertemplate="<b>%{y}</b><br>%{x} records<extra></extra>")
            fig.update_layout(xaxis_title="Records", yaxis_title=None)
            st.plotly_chart(style(fig, max(260, 34 * len(agg) + 100)), width="stretch")
        with rr:
            st.dataframe(cached("rejected_sample", run_id, 50), hide_index=True, width="stretch",
                         column_config={"entity": "Entity", "source_id": "Source id",
                                        "rejection_reason": "Reasons", "record_data": "Original record"})

    st.markdown("**Run history**")
    st.dataframe(
        runs[["run_id", "trigger_type", "status", "started_at", "duration_sec", "raw_batch",
              "total_extracted", "total_valid", "total_rejected", "total_loaded", "rejection_rate_pct"]],
        hide_index=True, width="stretch",
        column_config={"started_at": st.column_config.DatetimeColumn("Started (UTC)", format="YYYY-MM-DD HH:mm"),
                       "duration_sec": "Duration (s)", "rejection_rate_pct": "Rejected %"},
    )
