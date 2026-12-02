import os
import re
import time
from datetime import date

import httpx

from core import external_log
from services import auth_health

MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
    "january": 1, "february": 2, "march": 3, "april": 4, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
}

_MONTH_PAT = "|".join(sorted(MONTHS.keys(), key=len, reverse=True))
_DATE_RE = re.compile(rf"({_MONTH_PAT})\s+(\d{{1,2}})", re.IGNORECASE)
_RANGE_RE = re.compile(rf"({_MONTH_PAT})\s+(\d{{1,2}})\s*[-–]\s*(\d{{1,2}})", re.IGNORECASE)
_RANGE_CROSS_RE = re.compile(rf"({_MONTH_PAT})\s+(\d{{1,2}})\s*[-–]\s*({_MONTH_PAT})\s+(\d{{1,2}})", re.IGNORECASE)

BASE = "https://gateway.prod.bill.com/connect/v3"
PDF_SERVLET = "https://api.bill.com/Invoice2PdfServlet"
SESSION_TTL = 1800
LOGIN_REFUSED = (400, 401, 403)

_session_id = None
_session_ts = 0


def has_credentials() -> bool:
    return bool(os.environ.get("BILLCOM_DEV_KEY") and os.environ.get("BILLCOM_EMAIL")
                and os.environ.get("BILLCOM_PASSWORD") and os.environ.get("BILLCOM_ORG_ID"))


def parse_line_item_dates(descriptions, invoice_date_str):
    if isinstance(descriptions, str):
        descriptions = [descriptions]
    year = date.fromisoformat(invoice_date_str[:10]).year
    dates = []
    for desc in descriptions:
        for m in _RANGE_CROSS_RE.finditer(desc):
            try:
                dates.append(date(year, MONTHS[m.group(1).lower()], int(m.group(2))))
                dates.append(date(year, MONTHS[m.group(3).lower()], int(m.group(4))))
            except (ValueError, KeyError):
                pass
            continue
        for m in _RANGE_RE.finditer(desc):
            mon = MONTHS.get(m.group(1).lower())
            if not mon:
                continue
            try:
                dates.append(date(year, mon, int(m.group(2))))
                dates.append(date(year, mon, int(m.group(3))))
            except ValueError:
                pass
        for m in _DATE_RE.finditer(desc):
            mon = MONTHS.get(m.group(1).lower())
            if not mon:
                continue
            try:
                dates.append(date(year, mon, int(m.group(2))))
            except ValueError:
                pass
    if not dates:
        return None, None
    dates.sort()
    return dates[0].isoformat(), dates[-1].isoformat()


async def _get_session() -> str:
    global _session_id, _session_ts
    if _session_id and (time.time() - _session_ts) < SESSION_TTL:
        return _session_id
    async with external_log.aclient("billcom", timeout=30) as c:
        r = await c.post(f"{BASE}/login", json={
            "username": os.environ.get("BILLCOM_EMAIL", ""),
            "password": os.environ.get("BILLCOM_PASSWORD", ""),
            "organizationId": os.environ.get("BILLCOM_ORG_ID", ""),
            "devKey": os.environ.get("BILLCOM_DEV_KEY", ""),
        })
        if r.status_code in LOGIN_REFUSED:
            auth_health.record_broken("billcom", f"login answered {r.status_code}: {r.text[:300]}")
        r.raise_for_status()
        _session_id = r.json()["sessionId"]
        _session_ts = time.time()
        return _session_id


async def _headers() -> dict:
    sid = await _get_session()
    return {"devKey": os.environ.get("BILLCOM_DEV_KEY", ""), "sessionId": sid, "Content-Type": "application/json"}


async def _send(method: str, url: str, timeout: int = 30, pdf: bool = False,
                **kwargs) -> httpx.Response:
    """One call with the held session. Bill.com can end a session before
    SESSION_TTL, so a 401 drops it and the call runs once more on a fresh
    login. A 401 on the fresh login means the sign-in itself is gone."""
    global _session_id
    for attempt in range(2):
        h = await _headers()
        if pdf:
            h = {"devKey": h["devKey"], "sessionId": h["sessionId"]}
        async with external_log.aclient("billcom", timeout=timeout, follow_redirects=pdf) as c:
            r = await c.request(method, url, headers=h, **kwargs)
        if r.status_code != 401:
            break
        _session_id = None
        if attempt:
            auth_health.record_broken("billcom", f"{method} {url} answered 401 on a fresh login")
    r.raise_for_status()
    auth_health.record_ok("billcom")
    return r


async def create_invoice(customer_id: str, invoice_number: str, due_date: str, line_items: list) -> dict:
    r = await _send("POST", f"{BASE}/invoices", json={
        "customer": {"id": customer_id},
        "invoiceNumber": invoice_number,
        "dueDate": due_date,
        "invoiceLineItems": line_items,
        "processingOptions": {"sendEmail": False},
    })
    return r.json()


async def replace_invoice(invoice_id: str, customer_id: str, invoice_number: str, invoice_date: str,
                          due_date: str, line_items: list) -> dict:
    r = await _send("PUT", f"{BASE}/invoices/{invoice_id}", json={
        "customer": {"id": customer_id},
        "invoiceNumber": invoice_number,
        "invoiceDate": invoice_date,
        "dueDate": due_date,
        "invoiceLineItems": line_items,
        "processingOptions": {"sendEmail": False},
    })
    return r.json()


async def list_invoices(max_results: int = 100, customer_id: str | None = None) -> dict | list:
    params: dict = {"max": max_results}
    if customer_id:
        params["filters"] = f"customerId:eq:{customer_id}"
    r = await _send("GET", f"{BASE}/invoices", params=params)
    return r.json()


async def get_invoice(invoice_id: str) -> dict:
    r = await _send("GET", f"{BASE}/invoices/{invoice_id}")
    return r.json()


async def get_invoice_pdf(invoice_id: str) -> bytes:
    """Fetch the rendered invoice PDF via the legacy v2 servlet. The v3 API
    only exposes a PDF once BILL has sent the invoice (invoicePdfId stays all
    zeros on drafts), while this servlet renders drafts too and accepts the
    v3 gateway session."""
    r = await _send("GET", PDF_SERVLET, timeout=60, pdf=True,
                    params={"Id": invoice_id, "PresentationType": "PDF"})
    return r.content


async def list_customers(max_results: int = 100) -> dict | list:
    r = await _send("GET", f"{BASE}/customers", params={"max": max_results})
    return r.json()
