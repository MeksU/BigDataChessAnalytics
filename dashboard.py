import math
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.config import MONGO_ATLAS_DB, MONGO_DEMO_DB, MONGO_LOCAL_DB
from src.db import (
    get_atlas_client,
    get_atlas_db,
    get_local_client,
    get_local_db,
    is_atlas_configured,
)

st.set_page_config(
    page_title="Big Data Chess Analytics — Hadoop & MongoDB",
    page_icon="♟️",
    layout="wide",
)

ECO_VOLUME_NAMES = {
    "A": "A — Flank Openings",
    "B": "B — Semi-Open Games",
    "C": "C — Open Games & French",
    "D": "D — Closed & Semi-Closed",
    "E": "E — Indian Defenses",
}


@st.cache_data(ttl=30)
def load_data(demo_mode: bool):
    local_ok = False
    atlas_ok = False
    local_err = ""
    atlas_err = ""

    openings_df = pd.DataFrame()
    elo_time_df = pd.DataFrame()
    elo_diff_df = pd.DataFrame()
    meta_df = pd.DataFrame()
    eco_catalog_df = pd.DataFrame()
    volume_summary_df = pd.DataFrame()

    # 1. Load MapReduce aggregates & metadata from Local MongoDB (TLS + Auth)
    lc = None
    try:
        lc = get_local_client(timeout_ms=4000)
        ldb = get_local_db(lc, demo=demo_mode)
        openings_df = pd.DataFrame(list(ldb["mr_openings"].find({}, {"_id": 0})))
        elo_time_df = pd.DataFrame(list(ldb["mr_elo_time"].find({}, {"_id": 0})))
        elo_diff_df = pd.DataFrame(list(ldb["mr_elo_diff"].find({}, {"_id": 0})))
        meta_df = pd.DataFrame(list(ldb["etl_metadata"].find({}, {"_id": 0})))
        local_eco = list(get_local_db(lc, demo=False)["scraped_eco_catalog"].find({}, {"_id": 0}))
        if local_eco:
            eco_catalog_df = pd.DataFrame(local_eco)
        local_ok = True
    except Exception as exc:
        local_err = str(exc)
    finally:
        if lc is not None:
            lc.close()

    # 2. Load Web-Scraped ECO Encyclopedia & Cloud Summaries from MongoDB Atlas (TLS + Auth)
    if is_atlas_configured():
        ac = None
        try:
            ac = get_atlas_client(timeout_ms=6000)
            adb = get_atlas_db(ac)
            atlas_eco = list(adb["scraped_eco_catalog"].find({}, {"_id": 0}))
            if atlas_eco:
                eco_catalog_df = pd.DataFrame(atlas_eco)
            vol_col = "eco_volume_summary_demo" if demo_mode else "eco_volume_summary"
            vol_docs = list(adb[vol_col].find({}, {"_id": 0}))
            if vol_docs:
                volume_summary_df = pd.DataFrame(vol_docs)
            atlas_ok = True
        except Exception as exc:
            atlas_err = str(exc)
        finally:
            if ac is not None:
                ac.close()
    else:
        atlas_err = "Nie skonfigurowano MONGO_ATLAS_URI w .env"

    return {
        "local_ok": local_ok,
        "atlas_ok": atlas_ok,
        "local_err": local_err,
        "atlas_err": atlas_err,
        "openings": openings_df,
        "elo_time": elo_time_df,
        "elo_diff": elo_diff_df,
        "meta": meta_df,
        "eco_catalog": eco_catalog_df,
        "volume_summary": volume_summary_df,
    }


# ==================== SIDEBAR ====================
st.sidebar.title("♟️ Big Data Chess Analytics")
st.sidebar.caption("Apache Hadoop (HDFS + MapReduce) • MongoDB Local & Atlas (TLS)")

dataset_choice = st.sidebar.radio(
    "Zrodlo wynikow MapReduce:",
    options=["Pelny zbior 7.73 GB (chess_analytics)", "Probka demo 10k (chess_demo)"],
    index=0,
)
demo_mode = "chess_demo" in dataset_choice

if st.sidebar.button("Odswiez dane z baz MongoDB"):
    st.cache_data.clear()

data = load_data(demo_mode)

st.sidebar.markdown("---")
st.sidebar.subheader("Status polaczen (TLS + Auth)")
if data["local_ok"]:
    db_lbl = MONGO_DEMO_DB if demo_mode else MONGO_LOCAL_DB
    st.sidebar.success(f"Lokalne MongoDB (TLS): OK ({db_lbl})")
else:
    st.sidebar.error(f"Lokalne MongoDB: BLAD\n{data['local_err']}")

if data["atlas_ok"]:
    st.sidebar.success(f"MongoDB Atlas (TLS): OK ({MONGO_ATLAS_DB})")
else:
    st.sidebar.warning(f"MongoDB Atlas: {data['atlas_err']}")

# ==================== HEADER ====================
st.title("Analiza partii szachowych Lichess (Hadoop MapReduce + MongoDB)")
st.markdown(
    "Dane surowe (**7.73 GB**) przetwarzane w **HDFS / Hadoop Streaming**, "
    "wzbogacone o encyklopedie kodow **ECO zeskrapowana z Wikipedii**, "
    "zapisane idempotentnie po **TLS** w lokalnym MongoDB oraz chmurze **MongoDB Atlas**."
)

tab1, tab2, tab3, tab4 = st.tabs([
    "1. Przeglad i Jakosc Danych",
    "2. Otwarcia & Encyklopedia ECO",
    "3. ELO vs Tempo i Zakonczenia",
    "4. Kalibracja Elo i Przewaga Bialych",
])

# ==================== TAB 1: OVERVIEW & DATA QUALITY ====================
with tab1:
    st.subheader("Metryki przetwarzania Hadoop MapReduce i czyszczenia danych")
    meta_df = data["meta"]
    openings_df = data["openings"]
    eco_df = data["eco_catalog"]

    total_input = 0
    total_valid = 0
    dq_rows = []
    if not meta_df.empty and "data_quality" in meta_df.columns:
        op_meta = meta_df[meta_df["job_name"] == "openings"]
        chosen_row = op_meta.iloc[0] if not op_meta.empty else meta_df.iloc[0]
        dq = chosen_row["data_quality"] or {}
        total_input = dq.get("TotalInput", 0)
        total_valid = dq.get("ValidRecords", 0)
        for k, v in dq.items():
            if k.startswith("Rejected"):
                dq_rows.append({"Powod odrzucenia": k.replace("Rejected", ""), "Liczba rekordow": v})

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Wczytane partie (HDFS)", f"{total_input:,}".replace(",", " "))
    c2.metric("Poprawne po czyszczeniu", f"{total_valid:,}".replace(",", " "))
    c3.metric("Zagregowane otwarcia", f"{len(openings_df):,}".replace(",", " "))
    c4.metric("Kody ECO z Wikipedii", f"{len(eco_df):,}".replace(",", " "))

    if dq_rows:
        dq_chart_df = pd.DataFrame(dq_rows).sort_values("Liczba rekordow", ascending=False)
        fig_dq = px.bar(
            dq_chart_df,
            x="Powod odrzucenia",
            y="Liczba rekordow",
            text_auto=True,
            title="Odrzucone rekordy podczas walidacji i czyszczenia w Mapperze (Hadoop Counters)",
            color="Powod odrzucenia",
        )
        fig_dq.update_layout(showlegend=False)
        st.plotly_chart(fig_dq, use_container_width=True)

    if not meta_df.empty:
        st.markdown("#### Historia uruchomien zadan Hadoop MapReduce (`etl_metadata`)")
        display_cols = [c for c in ["job_name", "mode", "elapsed_seconds", "output_records", "input_hdfs", "completed_at"] if c in meta_df.columns]
        st.dataframe(meta_df[display_cols], use_container_width=True)
    else:
        st.info("Brak danych w kolekcji `etl_metadata`. Uruchom: `python main.py run-mr --mode sample` lub `--mode full`.")

# ==================== TAB 2: OPENINGS & SCRAPED ECO ====================
with tab2:
    st.subheader("Skutecznosc otwarc szachowych (Lichess HDFS + Web Scraping Wikipedia ECO)")
    openings_df = data["openings"]
    eco_df = data["eco_catalog"]
    vol_cloud_df = data["volume_summary"]

    if openings_df.empty:
        st.warning("Brak wynikow w kolekcji `mr_openings`.")
    else:
        merged = openings_df.copy()
        if not eco_df.empty:
            eco_cols = [c for c in ["eco", "name", "moves", "volume_name", "wiki_url"] if c in eco_df.columns]
            merged = merged.merge(
                eco_df[eco_cols].rename(columns={"name": "wiki_name", "moves": "wiki_moves"}),
                on="eco",
                how="left",
            )
        else:
            merged["volume_name"] = merged["volume"].map(ECO_VOLUME_NAMES)
            merged["wiki_moves"] = ""

        # Prefer pre-aggregated ECO volume summary from MongoDB Atlas when available
        if not vol_cloud_df.empty:
            vol_grp = vol_cloud_df.sort_values("volume").copy()
        else:
            vol_grp = (
                merged.groupby("volume", as_index=False)
                .apply(lambda g: pd.Series({
                    "total_games": g["total_games"].sum(),
                    "variants_count": len(g),
                    "white_win_pct": (g["white_win_pct"] * g["total_games"]).sum() / g["total_games"].sum(),
                    "black_win_pct": (g["black_win_pct"] * g["total_games"]).sum() / g["total_games"].sum(),
                    "draw_pct": (g["draw_pct"] * g["total_games"]).sum() / g["total_games"].sum(),
                    "avg_elo": (g["avg_elo"] * g["total_games"]).sum() / g["total_games"].sum(),
                    "avg_moves": (g["avg_moves"] * g["total_games"]).sum() / g["total_games"].sum(),
                }), include_groups=False)
            )
        vol_grp["Rodzina ECO"] = vol_grp["volume"].map(ECO_VOLUME_NAMES)

        col_l, col_r = st.columns(2)
        with col_l:
            fig_vol = px.bar(
                vol_grp,
                x="Rodzina ECO",
                y="total_games",
                color="avg_elo",
                text_auto=".2s",
                title="Popularnosc 5 rodzin ECO (kolor = srednie ELO)",
                labels={"total_games": "Liczba partii", "avg_elo": "Sr. ELO"},
            )
            st.plotly_chart(fig_vol, use_container_width=True)
        with col_r:
            vol_melt = vol_grp.melt(
                id_vars=["Rodzina ECO"],
                value_vars=["white_win_pct", "black_win_pct", "draw_pct"],
                var_name="Wynik",
                value_name="Procent",
            )
            vol_melt["Wynik"] = vol_melt["Wynik"].map({
                "white_win_pct": "Wygrana bialych (%)",
                "black_win_pct": "Wygrana czarnych (%)",
                "draw_pct": "Remis (%)",
            })
            fig_wr = px.bar(
                vol_melt,
                x="Rodzina ECO",
                y="Procent",
                color="Wynik",
                barmode="group",
                title="Skutecznosc wedlug rodziny otwarc ECO",
            )
            st.plotly_chart(fig_wr, use_container_width=True)

        st.markdown("---")
        f1, f2, f3 = st.columns(3)
        selected_vols = f1.multiselect(
            "Filtruj rodziny ECO:",
            options=sorted(merged["volume"].unique().tolist()),
            default=sorted(merged["volume"].unique().tolist()),
        )
        min_g = int(merged["total_games"].min())
        max_g = int(merged["total_games"].max())
        slider_max = min(max_g, 50000)
        if slider_max > min_g:
            default_min_games = min(1000, max(min_g, slider_max // 5))
            min_games = f2.slider(
                "Minimalna liczba partii:",
                min_value=min_g,
                max_value=slider_max,
                value=default_min_games,
            )
        else:
            min_games = min_g
            f2.caption(f"Minimalna liczba partii: {min_g}")

        sort_by = f3.selectbox(
            "Sortuj Top 15 otwarc wedlug:",
            options=["total_games", "white_win_pct", "black_win_pct", "avg_elo", "avg_moves"],
            format_func=lambda x: {
                "total_games": "Najpopularniejsze (liczba gier)",
                "white_win_pct": "Najwyzszy win-rate bialych (%)",
                "black_win_pct": "Najwyzszy win-rate czarnych (%)",
                "avg_elo": "Najwyzsze srednie ELO graczy",
                "avg_moves": "Najdluzsze partie (sr. liczba ruchow)",
            }[x],
        )

        filtered = merged[(merged["volume"].isin(selected_vols)) & (merged["total_games"] >= min_games)]
        if filtered.empty:
            st.info("Brak otwarc spelniajacych wybrane filtry. Zmniejsz prog liczby partii lub zaznacz rodzine ECO.")
        else:
            top15 = filtered.sort_values(sort_by, ascending=False).head(15)

            fig_top = px.bar(
                top15.iloc[::-1],
                x=sort_by,
                y="opening",
                color="volume",
                hover_data=["eco", "total_games", "white_win_pct", "black_win_pct", "avg_elo", "std_elo", "avg_moves"],
                orientation="h",
                title=f"Top 15 otwarc ({sort_by})",
                height=520,
            )
            fig_top.update_yaxes(
                categoryorder="array",
                categoryarray=top15.iloc[::-1]["opening"].tolist(),
            )
            st.plotly_chart(fig_top, use_container_width=True)

            scatter_df = filtered.sort_values("total_games", ascending=False).head(300)
            fig_scatter = px.scatter(
                scatter_df,
                x="avg_elo",
                y="avg_moves",
                size="total_games",
                color="volume",
                hover_name="opening",
                hover_data=["eco", "white_win_pct", "black_win_pct", "std_elo", "wiki_moves"],
                title="Zaleznosc: srednie ELO graczy vs srednia dlugosc partii (rozmiar = liczba gier)",
                labels={"avg_elo": "Srednie ELO", "avg_moves": "Srednia liczba ruchow"},
            )
            st.plotly_chart(fig_scatter, use_container_width=True)

            st.markdown("#### Zestawienie tabelaryczne (polaczone z encyklopedia ECO z Wikipedii)")
            table_cols = [
                c for c in [
                    "eco", "opening", "wiki_name", "total_games",
                    "white_win_pct", "black_win_pct", "draw_pct",
                    "avg_elo", "std_elo", "avg_moves", "wiki_moves",
                ]
                if c in filtered.columns
            ]
            st.dataframe(filtered.sort_values(sort_by, ascending=False)[table_cols].head(100), use_container_width=True)

# ==================== TAB 3: ELO VS TIME CONTROL & TERMINATION ====================
with tab3:
    st.subheader("Wplyw rankingu ELO i tempa gry na sposob zakonczenia partii")
    et_df = data["elo_time"]

    if et_df.empty:
        st.warning("Brak wynikow w kolekcji `mr_elo_time`.")
    else:
        et_df = et_df.sort_values(["elo_order", "time_category"])
        elo_order_list = et_df.sort_values("elo_order")["elo_bucket"].unique().tolist()

        c_a, c_b = st.columns(2)
        with c_a:
            fig_tf = px.line(
                et_df,
                x="elo_bucket",
                y="time_forfeit_pct",
                color="time_category",
                markers=True,
                category_orders={"elo_bucket": elo_order_list},
                title="Odsetek przegranych na czas (Time forfeit %) wg ELO i tempa",
                labels={"elo_bucket": "Przedzial ELO", "time_forfeit_pct": "Time forfeit (%)", "time_category": "Tempo gry"},
            )
            st.plotly_chart(fig_tf, use_container_width=True)

        with c_b:
            fig_dr = px.line(
                et_df,
                x="elo_bucket",
                y="draw_pct",
                color="time_category",
                markers=True,
                category_orders={"elo_bucket": elo_order_list},
                title="Odsetek remisow (%) wg ELO i tempa gry",
                labels={"elo_bucket": "Przedzial ELO", "draw_pct": "Remisy (%)", "time_category": "Tempo gry"},
            )
            st.plotly_chart(fig_dr, use_container_width=True)

        fig_mv = px.bar(
            et_df,
            x="elo_bucket",
            y="avg_moves",
            color="time_category",
            barmode="group",
            category_orders={"elo_bucket": elo_order_list},
            title="Srednia dlugosc partii (liczba ruchow) w zaleznosci od ELO i tempa gry",
            labels={"elo_bucket": "Przedzial ELO", "avg_moves": "Sr. liczba ruchow", "time_category": "Tempo gry"},
        )
        st.plotly_chart(fig_mv, use_container_width=True)

        st.dataframe(
            et_df[["elo_bucket", "time_category", "total_games", "normal_pct", "time_forfeit_pct", "draw_pct", "avg_moves"]],
            use_container_width=True,
        )

# ==================== TAB 4: ELO CALIBRATION & WHITE ADVANTAGE ====================
with tab4:
    st.subheader("Kalibracja systemu Elo oraz pomiar przewagi pierwszego ruchu (bialych)")
    ed_df = data["elo_diff"]

    if ed_df.empty:
        st.warning("Brak wynikow w kolekcji `mr_elo_diff`.")
    else:
        ed_df = ed_df.sort_values("diff_bucket")

        zero_row = ed_df[ed_df["diff_bucket"] == 0]
        if not zero_row.empty:
            s0 = float(zero_row.iloc[0]["empirical_white_score"])
            elo_adv = -400.0 * math.log10((1.0 / s0) - 1.0) if 0 < s0 < 1 else 0.0
            k1, k2, k3 = st.columns(3)
            k1.metric("Wynik bialych przy dELO = 0", f"{s0 * 100:.2f}%", f"{(s0 - 0.5) * 100:+.2f} pp vs 50%")
            k2.metric("Ekwiwalent przewagi bialych w ELO", f"{elo_adv:+.1f} pkt ELO")
            k3.metric("Liczba partii w przedziale dELO = 0", f"{int(zero_row.iloc[0]['total_games']):,}".replace(",", " "))

        fig_cal = go.Figure()
        fig_cal.add_trace(go.Scatter(
            x=ed_df["avg_diff"],
            y=ed_df["empirical_white_score"] * 100,
            mode="lines+markers",
            name="Empiryczny wynik bialych (Lichess MapReduce)",
            line=dict(color="#1f77b4", width=3),
        ))
        fig_cal.add_trace(go.Scatter(
            x=ed_df["avg_diff"],
            y=ed_df["expected_elo_score"] * 100,
            mode="lines",
            name="Teoretyczny wzor Elo: 1 / (1 + 10^(-dELO/400))",
            line=dict(color="#d62728", width=2, dash="dash"),
        ))
        fig_cal.update_layout(
            title="Krzywa kalibracji: wynik empiryczny bialych vs model teoretyczny Elo",
            xaxis_title="Roznica rankingu (WhiteElo - BlackElo)",
            yaxis_title="Oczekiwany wynik punktowy bialych (%)",
            hovermode="x unified",
        )
        st.plotly_chart(fig_cal, use_container_width=True)

        fig_delta = px.bar(
            ed_df,
            x="diff_bucket",
            y=ed_df["score_delta"] * 100,
            title="Przewaga pierwszego ruchu: Empiryczny - Teoretyczny wynik bialych (punkty procentowe)",
            labels={"diff_bucket": "Przedzial (WhiteElo - BlackElo)", "y": "Odchylenie (pp)"},
        )
        st.plotly_chart(fig_delta, use_container_width=True)

        st.dataframe(ed_df, use_container_width=True)
