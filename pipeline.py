import hashlib
import io
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import feedparser
import requests
import yfinance as yf
from bs4 import BeautifulSoup
from google import genai
from google.genai import types
from pydantic import BaseModel, Field
from pypdf import PdfReader

IST = timezone(timedelta(hours=5, minutes=30))
STATE_FILE = Path("state/watcher_state.json")
X_STATE_FILE = Path("state/x_since_id.txt")

RSS_FEEDS = [
    "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
    "https://www.livemint.com/rss/markets",
    "https://www.business-standard.com/rss/markets-106.rss",
]

X_HANDLES = ["Sharad9Dubey", "blitzkreigm", "_prashantnair", "REDBOXINDIA"]

NOISE_KEYWORDS = [
    "trading window",
    "closure of trading window",
    "duplicate share certificate",
    "loss of share certificate",
    "board meeting intimation",
    "newspaper publication",
    "postal ballot",
    "reconciliation of share capital",
    "investor grievance",
    "certificate under regulation 74",
]

MAX_AI_CALLS_PER_RUN = int(os.environ.get("MAX_AI_CALLS_PER_RUN", "30"))
GST_RATE = 0.18

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/pdf,*/*;q=0.8",
    "Accept-Language": "en-IN,en;q=0.9",
}


class MTFExtraction(BaseModel):
    is_relevant: bool = Field(
        description="నిర్దిష్ట లిస్టెడ్ ఇండియన్ స్టాక్‌పై బలమైన ట్రేడబుల్ క్యాటలిస్ట్ ఉందా"
    )
    company_name: str = Field(description="ప్రధాన లిస్టెడ్ ఇండియన్ కంపెనీ పేరు")
    nse_symbol: Optional[str] = Field(
        default=None,
        description="కచ్చితమైన NSE సింబల్ మాత్రమే (.NS లేకుండా, ఉదా: ASHOKA, BEL, PREMEXPLN)",
    )
    bse_code: Optional[str] = Field(
        default=None,
        description="6 అంకెల BSE స్క్రిప్ కోడ్ (.BO లేకుండా, తెలిస్తే మాత్రమే)",
    )
    catalyst_type: str = Field(
        description="Order Win / Earnings / Brokerage Upgrade / Bulk Deal / Guidance / M&A / Other"
    )
    order_value_cr: Optional[float] = Field(
        default=None,
        description="ఆర్డర్/కాంట్రాక్ట్ విలువ ₹ కోట్లలో మాత్రమే (JV అయితే ఈ కంపెనీ వాటా మాత్రమే; లేకపోతే null)",
    )
    execution_years: Optional[float] = Field(
        default=None,
        description="ఆర్డర్ ఎగ్జిక్యూషన్ కాలం సంవత్సరాల్లో (ఉదా: 18 నెలలు = 1.5; చెప్పకపోతే null)",
    )
    score: int = Field(ge=1, le=10, description="1 నుండి 10 వరకు కన్విక్షన్ స్కోర్")
    red_flags: list[str] = Field(
        default_factory=list,
        description="Priced-in రిస్క్, మార్జిన్/పేమెంట్ ఒత్తిడి లేదా ఇతర నెగటివ్ పాయింట్లు",
    )
    telugu_summary: str = Field(
        description="Telegram లో పంపడానికి 2-3 వాక్యాల స్పష్టమైన, హైప్ లేని తెలుగు విశ్లేషణ"
    )


def load_brokers_from_env() -> list[dict]:
    """YAML లోని env వేరియబుల్స్ నుండి Zerodha & Angel One MTF సెట్టింగ్స్ చదువుతుంది."""
    return [
        {
            "name": "Zerodha",
            "leverage": float(os.environ.get("ZERODHA_LEVERAGE", "4.0")),
            "daily_int_pct": float(os.environ.get("ZERODHA_DAILY_INT_PCT", "0.040")),
            "brok_pct": float(os.environ.get("ZERODHA_BROK_PCT", "0.30")),
            "brok_cap": float(os.environ.get("ZERODHA_BROK_CAP", "20.0")),
            "brok_min": float(os.environ.get("ZERODHA_BROK_MIN", "0.0")),
            "pledge_roundtrip": float(os.environ.get("ZERODHA_PLEDGE_ROUNDTRIP", "30.0")),
        },
        {
            "name": "Angel One",
            "leverage": float(os.environ.get("ANGELONE_LEVERAGE", "4.0")),
            "daily_int_pct": float(os.environ.get("ANGELONE_DAILY_INT_PCT", "0.041")),
            "brok_pct": float(os.environ.get("ANGELONE_BROK_PCT", "0.10")),
            "brok_cap": float(os.environ.get("ANGELONE_BROK_CAP", "20.0")),
            "brok_min": float(os.environ.get("ANGELONE_BROK_MIN", "2.0")),
            "pledge_roundtrip": float(os.environ.get("ANGELONE_PLEDGE_ROUNDTRIP", "40.0")),
        },
    ]


def today_ist() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d")


def load_state() -> dict:
    if not STATE_FILE.exists():
        return {"seen_items": [], "alerted_today": {}}
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        today = today_ist()
        alerted_today = {
            k: v for k, v in data.get("alerted_today", {}).items() if k.startswith(f"{today}:")
        }
        return {
            "seen_items": data.get("seen_items", [])[-2500:],
            "alerted_today": alerted_today,
        }
    except Exception:
        return {"seen_items": [], "alerted_today": {}}


def save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    state["seen_items"] = state["seen_items"][-2500:]
    STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


def item_hash(title: str, link: str) -> str:
    return hashlib.sha256(f"{title}|{link}".encode("utf-8")).hexdigest()[:16]


def looks_like_noise(text: str) -> bool:
    t = text.lower()
    return any(k in t for k in NOISE_KEYWORDS)


def fetch_rss_items() -> list[dict]:
    items = []
    for feed_url in RSS_FEEDS:
        try:
            parsed = feedparser.parse(feed_url)
            for entry in parsed.entries[:15]:
                title = (entry.get("title") or "").strip()
                link = (entry.get("link") or "").strip()
                summary = (entry.get("summary") or "").strip()
                if title:
                    items.append(
                        {
                            "source": "RSS News",
                            "title": title,
                            "summary": summary,
                            "link": link,
                            "fetch_url": True,
                        }
                    )
        except Exception as exc:
            print(f"RSS warning ({feed_url}): {exc}")
    return items


def fetch_bse_announcements() -> list[dict]:
    today_bse = datetime.now(IST).strftime("%Y%m%d")
    url = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
    params = {
        "pageno": "1",
        "strCat": "Company Update",
        "strPrevDate": today_bse,
        "strScrip": "",
        "strSearch": "P",
        "strToDate": today_bse,
        "strType": "C",
        "subcategory": "Award of Order / Receipt of Order",
    }
    headers = {
        **HTTP_HEADERS,
        "Referer": "https://www.bseindia.com/",
        "Origin": "https://www.bseindia.com",
        "Accept": "application/json, text/plain, */*",
    }
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=12)
        if resp.status_code != 200:
            print(f"BSE API skipped (status {resp.status_code})")
            return []
        rows = resp.json().get("Table", []) or []
    except Exception as exc:
        print(f"BSE API skipped: {exc}")
        return []

    items = []
    for row in rows[:20]:
        headline = (row.get("HEADLINE") or row.get("NEWSSUB") or "").strip()
        company = (row.get("SLONGNAME") or "").strip()
        scrip_cd = str(row.get("SCRIP_CD") or "").strip()
        att = (row.get("ATTACHMENTNAME") or "").strip()
        pdf_link = (
            f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}" if att else ""
        )
        if headline:
            items.append(
                {
                    "source": "BSE Filing",
                    "title": f"BSE [{company} | {scrip_cd}]: {headline}",
                    "summary": f"Company: {company}, BSE Code: {scrip_cd}. {headline}",
                    "link": pdf_link,
                    "fetch_url": bool(pdf_link),
                }
            )
    return items


def fetch_x_posts(bearer_token: str) -> list[dict]:
    if not bearer_token:
        return []

    url = "https://api.x.com/2/tweets/search/recent"
    from_clause = " OR ".join(f"from:{h}" for h in X_HANDLES)
    params = {
        "query": f"({from_clause}) -is:retweet -is:reply",
        "max_results": 25,
        "tweet.fields": "created_at,author_id",
        "expansions": "author_id",
        "user.fields": "username",
    }

    if X_STATE_FILE.exists():
        since_id = X_STATE_FILE.read_text(encoding="utf-8").strip()
        if since_id:
            params["since_id"] = since_id

    headers = {"Authorization": f"Bearer {bearer_token}"}
    try:
        resp = requests.get(url, headers=headers, params=params, timeout=15)
        if resp.status_code == 400 and "since_id" in params:
            params.pop("since_id")
            resp = requests.get(url, headers=headers, params=params, timeout=15)
        if resp.status_code != 200:
            print(f"X API skipped ({resp.status_code}): {resp.text[:150]}")
            return []
        payload = resp.json()
    except Exception as exc:
        print(f"X API skipped: {exc}")
        return []

    tweets = payload.get("data", []) or []
    newest_id = payload.get("meta", {}).get("newest_id")
    if newest_id:
        X_STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        X_STATE_FILE.write_text(str(newest_id), encoding="utf-8")

    users = {
        u["id"]: u["username"]
        for u in payload.get("includes", {}).get("users", [])
    }

    items = []
    for tw in tweets:
        text = (tw.get("text") or "").strip()
        if len(text) < 30:
            continue
        username = users.get(tw.get("author_id", ""), "unknown")
        items.append(
            {
                "source": f"X (@{username})",
                "title": f"X (@{username}): {text[:95]}",
                "summary": text,
                "link": f"https://x.com/{username}/status/{tw['id']}",
                "fetch_url": False,
            }
        )
    return items


def fetch_full_content(url: str) -> tuple[str, Optional[bytes]]:
    if not url:
        return "", None
    try:
        resp = requests.get(url, headers=HTTP_HEADERS, timeout=18, allow_redirects=True)
        resp.raise_for_status()
    except Exception as exc:
        print(f"Content fetch skipped ({url}): {exc}")
        return "", None

    ctype = resp.headers.get("Content-Type", "").lower()
    is_pdf = "application/pdf" in ctype or url.lower().split("?")[0].endswith(".pdf")

    if is_pdf:
        pdf_bytes = resp.content
        pages = []
        try:
            reader = PdfReader(io.BytesIO(pdf_bytes))
            for page in reader.pages[:6]:
                txt = (page.extract_text() or "").strip()
                if txt:
                    pages.append(txt)
        except Exception:
            pass
        full_text = "\n".join(pages).strip()
        if len(full_text) < 150 and len(pdf_bytes) <= 8 * 1024 * 1024:
            return "", pdf_bytes
        return full_text[:14000], None

    soup = BeautifulSoup(resp.text, "html.parser")
    for tag in soup(["script", "style", "nav", "footer", "header", "aside", "noscript"]):
        tag.decompose()
    paragraphs = [p.get_text(" ", strip=True) for p in soup.find_all("p")]
    clean = "\n".join(p for p in paragraphs if len(p) > 30)
    return (clean or soup.get_text(" ", strip=True))[:11000], None


def analyze_with_gemini(
    client: genai.Client,
    item: dict,
    full_text: str,
    pdf_bytes: Optional[bytes],
) -> MTFExtraction:
    prompt = f"""
నువ్వు ఒక సీనియర్ ఇండియన్ స్టాక్ మార్కెట్ ఈక్విటీ రీసెర్చ్ అనలిస్ట్ (NSE/BSE) మరియు కఠినమైన MTF రిస్క్ ఫిల్టర్‌వి.
కింది అప్‌డేట్‌ను విశ్లేషించు.

నియమాలు:
1. ఇది X పోస్ట్ లేదా జనరల్ న్యూస్ అయితే — పర్సనల్, పాలిటిక్స్, మార్కెట్ ఓవర్‌వ్యూ, లేదా రొటీన్ కామెంటరీని `is_relevant = false` చేయి. కేవలం ఒక నిర్దిష్ట లిస్టెడ్ కంపెనీకి బలమైన ఆర్డర్ విన్, అంచనాలకు మించిన రిజల్ట్స్, బ్రోకరేజ్ అప్‌గ్రేడ్, మేనేజ్‌మెంట్ గైడెన్స్, లేదా పెద్ద బల్క్ డీల్ ఉన్నప్పుడే `is_relevant = true` ఇవ్వు.
2. ఆర్డర్ విలువ లక్షలు/మిలియన్లలో ఉంటే కచ్చితంగా ₹ కోట్లలోకి (Crores) మార్చి `order_value_cr` లో ఇవ్వు. JV ఆర్డర్ అయితే ఈ కంపెనీ వాటా స్పష్టంగా ఉంటే అదే విలువ ఇవ్వు.
3. ఎగ్జిక్యూషన్ కాలం నెలల్లో ఉంటే సంవత్సరాల్లోకి మార్చు (ఉదా: 24 నెలలు = 2.0).
4. Market Cap, Revenue, లైవ్ ధరలను నువ్వు ఊహించకు (అవి Python లో విడిగా లెక్కించబడతాయి).
5. `red_flags` లో తప్పకుండా కనీసం 1–2 నిజమైన రిస్కులు (Priced-in, మార్జిన్, GST/JV స్పష్టత లోపం, లేదా అప్పులు) రాయి.

Source: {item['source']}
Title: {item['title']}
Summary: {item['summary']}
Link: {item['link']}

Extracted Text:
{full_text if full_text else "(అదనపు టెక్స్ట్ లేదు — పైన ఉన్న సమ్మరీ/PDF ఆధారంగా విశ్లేషించు)"}
"""
    contents: list = [prompt]
    if pdf_bytes:
        contents.append(types.Part.from_bytes(data=pdf_bytes, mime_type="application/pdf"))

    resp = client.models.generate_content(
        model="gemini-2.5-flash",
        contents=contents,
        config=types.GenerateContentConfig(
            response_mime_type="application/json",
            response_schema=MTFExtraction,
            temperature=0.1,
        ),
    )
    return MTFExtraction.model_validate_json(resp.text)


def fetch_financials_and_momentum(
    nse_symbol: Optional[str], bse_code: Optional[str]
) -> dict:
    result = {
        "ticker": None,
        "mcap_cr": None,
        "rev_cr": None,
        "last_price": None,
        "day_pct": None,
        "five_day_pct": None,
        "rvol": None,
    }
    candidates = []
    if nse_symbol:
        clean = nse_symbol.strip().upper().replace(".NS", "").replace(".BO", "")
        candidates.append(f"{clean}.NS")
    if bse_code:
        clean_bse = bse_code.strip().replace(".BO", "").replace(".NS", "")
        candidates.append(f"{clean_bse}.BO")

    for sym in candidates:
        try:
            tk = yf.Ticker(sym)
            info = tk.info or {}
            if info.get("currency") and info.get("currency") != "INR":
                continue

            mcap_raw = info.get("marketCap")
            if not mcap_raw:
                try:
                    mcap_raw = tk.fast_info.get("marketCap")
                except Exception:
                    mcap_raw = None

            rev_raw = info.get("totalRevenue")
            if not rev_raw:
                try:
                    inc = tk.income_stmt
                    if inc is not None and not inc.empty and "Total Revenue" in inc.index:
                        vals = inc.loc["Total Revenue"].dropna()
                        if not vals.empty:
                            rev_raw = float(vals.iloc[0])
                except Exception:
                    rev_raw = None

            hist = tk.history(period="1mo")
            if mcap_raw or rev_raw or (hist is not None and len(hist) >= 2):
                result["ticker"] = sym
                result["mcap_cr"] = round(float(mcap_raw) / 1e7, 2) if mcap_raw else None
                result["rev_cr"] = round(float(rev_raw) / 1e7, 2) if rev_raw else None

                if hist is not None and len(hist) >= 2:
                    last_c = float(hist["Close"].iloc[-1])
                    prev_c = float(hist["Close"].iloc[-2])
                    base_5d = float(hist["Close"].iloc[max(0, len(hist) - 6)])
                    result["last_price"] = round(last_c, 2)
                    if prev_c > 0:
                        result["day_pct"] = round(((last_c - prev_c) / prev_c) * 100, 2)
                    if base_5d > 0:
                        result["five_day_pct"] = round(((last_c - base_5d) / base_5d) * 100, 2)

                    avg_vol = float(hist["Volume"].iloc[:-1].tail(20).mean())
                    last_vol = float(hist["Volume"].iloc[-1])
                    if avg_vol > 0:
                        result["rvol"] = round(last_vol / avg_vol, 2)
                return result
        except Exception as exc:
            print(f"yfinance warning ({sym}): {exc}")

    return result


def format_multi_broker_mtf(
    brokers: list[dict], sample_capital: float, hold_days: int
) -> str:
    """Zerodha vs Angel One వడ్డీ + బ్రోకరేజ్ + ప్లెడ్జ్/అన్‌ప్లెడ్జ్ + 18% GST లెక్కిస్తుంది."""
    rows = []
    for b in brokers:
        lev = b["leverage"]
        total_pos = sample_capital * lev
        funded_amt = max(0.0, total_pos - sample_capital)

        interest_rs = funded_amt * (b["daily_int_pct"] / 100.0) * hold_days
        one_side_brok = min(total_pos * (b["brok_pct"] / 100.0), b["brok_cap"])
        one_side_brok = max(one_side_brok, b["brok_min"])
        roundtrip_brok = one_side_brok * 2.0

        taxable_fees = roundtrip_brok + b["pledge_roundtrip"]
        gst_rs = taxable_fees * GST_RATE
        total_broker_cost = interest_rs + taxable_fees + gst_rs

        breakeven_pct = (total_broker_cost / total_pos) * 100.0 if total_pos > 0 else 0.0
        drop_5_hit = 5.0 * lev

        rows.append(
            {
                "name": b["name"],
                "lev": lev,
                "interest_rs": interest_rs,
                "total_cost": total_broker_cost,
                "be_pct": breakeven_pct,
                "drop_5_hit": drop_5_hit,
            }
        )

    rows.sort(key=lambda x: x["be_pct"])

    lines = [
        f"🧮 Zerodha vs Angel One MTF (₹{sample_capital:,.0f} Capital | {hold_days} Days):"
    ]
    for idx, r in enumerate(rows):
        tag = " ✅ Lowest" if idx == 0 else ""
        lines.append(
            f"• {r['name']} ({r['lev']:g}x): Int ₹{r['interest_rs']:,.0f} | "
            f"Total ~₹{r['total_cost']:,.0f} | BE: {r['be_pct']:.2f}% | "
            f"-5% Hit: -{r['drop_5_hit']:.0f}%{tag}"
        )
    lines.append("  (బ్రోకరేజ్, ప్లెడ్జ్/అన్‌ప్లెడ్జ్, GST కలిపి; STT/స్టాంప్ డ్యూటీ అదనం)")
    return "\n".join(lines)


def build_telegram_message(
    item: dict,
    analysis: MTFExtraction,
    fin: dict,
    brokers: list[dict],
    sample_capital: float,
    hold_days: int,
) -> str:
    mcap = fin["mcap_cr"]
    rev = fin["rev_cr"]
    order_cr = analysis.order_value_cr
    exec_yrs = analysis.execution_years

    fin_lines = [
        f"• Market Cap: ₹{mcap:,.2f} Cr" if mcap else "• Market Cap: N/A",
        f"• Annual Revenue (TTM): ₹{rev:,.2f} Cr" if rev else "• Annual Revenue (TTM): N/A",
    ]
    if order_cr and order_cr > 0:
        fin_lines.append(f"• Order Value: ₹{order_cr:,.2f} Cr")
        if mcap and mcap > 0:
            fin_lines.append(f"• Order % of Market Cap: {(order_cr / mcap) * 100:.2f}%")
        if rev and rev > 0:
            pct_rev = (order_cr / rev) * 100
            fin_lines.append(f"• Order % of Revenue: {pct_rev:.2f}%")
            if exec_yrs and exec_yrs > 0:
                fin_lines.append(
                    f"• Execution: {exec_yrs:g} yrs → ఏడాదికి Revenue Boost: ~{pct_rev / exec_yrs:.2f}%"
                )

    mom_lines = []
    if fin["last_price"] is not None:
        chasing_flag = ""
        if (fin["day_pct"] or 0) >= 7.0 or (fin["five_day_pct"] or 0) >= 15.0:
            chasing_flag = "\n⚠️ CHASING RISK: స్టాక్ ఆల్రెడీ భారీగా పెరిగింది!"
        rvol_str = f"{fin['rvol']}x" if fin["rvol"] is not None else "N/A"
        day_str = f"{fin['day_pct']:+.2f}%" if fin["day_pct"] is not None else "N/A"
        five_str = f"{fin['five_day_pct']:+.2f}%" if fin["five_day_pct"] is not None else "N/A"
        mom_lines.append(f"• Price (Delayed): ₹{fin['last_price']:,.2f} | RVOL: {rvol_str}")
        mom_lines.append(f"• 1D Move: {day_str} | 5D Move: {five_str}{chasing_flag}")
    else:
        mom_lines.append("• Price / Momentum: డేటా లభ్యం కాలేదు")

    mtf_block = format_multi_broker_mtf(brokers, sample_capital, hold_days)

    red_flags = (
        "\n".join(f"  - {rf}" for rf in analysis.red_flags)
        if analysis.red_flags
        else "  - ఫైలింగ్‌లో GST/JV & మార్జిన్ వివరాలు ఒకసారి చెక్ చేయండి"
    )

    ticker_label = fin["ticker"] or analysis.nse_symbol or "N/A"
    return (
        f"📌 MTF / Rally Alert — Score: {analysis.score}/10\n"
        f"🏢 {analysis.company_name} ({ticker_label})\n"
        f"🏷️ {analysis.catalyst_type} | Source: {item['source']}\n"
        f"📰 {item['title']}\n\n"
        f"📊 Financial Impact (Python):\n" + "\n".join(fin_lines) + "\n\n"
        f"📈 Momentum & Volume:\n" + "\n".join(mom_lines) + "\n\n"
        f"{mtf_block}\n\n"
        f"💡 విశ్లేషణ:\n{analysis.telugu_summary}\n\n"
        f"⚠️ Red Flags:\n{red_flags}\n\n"
        f"🔗 {item['link']}"
    )


def send_telegram(token: str, chat_id: str, text: str) -> None:
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    resp = requests.post(
        url,
        json={"chat_id": chat_id, "text": text[:4000], "disable_web_page_preview": True},
        timeout=20,
    )
    resp.raise_for_status()


def main() -> None:
    gemini_key = os.environ["GEMINI_API_KEY"]
    tg_token = os.environ["TELEGRAM_BOT_TOKEN"]
    tg_chat_id = os.environ["TELEGRAM_CHAT_ID"]
    x_token = os.environ.get("X_BEARER_TOKEN", "").strip()

    min_score = int(os.environ.get("MIN_MTF_SCORE", "7"))
    sample_capital = float(os.environ.get("MTF_SAMPLE_CAPITAL", "50000"))
    hold_days = int(os.environ.get("MTF_HOLD_DAYS", "10"))
    brokers = load_brokers_from_env()

    client = genai.Client(api_key=gemini_key)
    state = load_state()
    seen_set = set(state["seen_items"])
    alerted_today: dict = state["alerted_today"]
    today = today_ist()

    all_items = fetch_bse_announcements() + fetch_x_posts(x_token) + fetch_rss_items()

    ai_calls = 0
    alerts_sent = 0

    for item in all_items:
        if ai_calls >= MAX_AI_CALLS_PER_RUN:
            break

        uid = item_hash(item["title"], item["link"])
        if uid in seen_set:
            continue
        seen_set.add(uid)
        state["seen_items"].append(uid)

        if looks_like_noise(item["title"]):
            continue

        full_text, pdf_bytes = (
            fetch_full_content(item["link"]) if item.get("fetch_url") else ("", None)
        )

        try:
            analysis = analyze_with_gemini(client, item, full_text, pdf_bytes)
            ai_calls += 1
        except Exception as exc:
            print(f"Gemini warning on '{item['title'][:50]}': {exc}")
            continue

        if not (analysis.is_relevant and analysis.score >= min_score):
            time.sleep(0.6)
            continue

        fin = fetch_financials_and_momentum(analysis.nse_symbol, analysis.bse_code)

        comp_key = f"{today}:{(fin['ticker'] or analysis.nse_symbol or analysis.company_name).upper()}"
        prev_score = alerted_today.get(comp_key, 0)
        if prev_score and analysis.score < prev_score + 2:
            print(f"Duplicate skipped for {comp_key} (prev {prev_score}, new {analysis.score})")
            continue

        msg = build_telegram_message(
            item, analysis, fin, brokers, sample_capital, hold_days
        )
        send_telegram(tg_token, tg_chat_id, msg)
        alerted_today[comp_key] = analysis.score
        alerts_sent += 1
        time.sleep(1.0)

    state["alerted_today"] = alerted_today
    save_state(state)
    print(f"Done. AI calls: {ai_calls} | Alerts sent: {alerts_sent}")


if __name__ == "__main__":
    main()
