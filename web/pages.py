import re
from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse, RedirectResponse

from web.state import _config


TEMPLATES_DIR = Path(__file__).parent.parent / "templates"

router = APIRouter()

_TITLE_RE = re.compile(r"<title>([^<]*)</title>")


def _rewrite_title(html: str) -> str:
    key = (_config.get("job", {}) or {}).get("key", "") or ""
    prefix = key.capitalize()
    def _sub(m: "re.Match[str]") -> str:
        body = m.group(1).strip()
        if body == "frshty":
            page = "Dashboard"
        elif " — frshty" in body:
            page = body.split(" — frshty")[0].strip()
        else:
            page = body
        new = f"{prefix} - {page}" if prefix else page
        return f"<title>{new}</title>"
    return _TITLE_RE.sub(_sub, html, count=1)


def _template(name: str) -> HTMLResponse:
    return HTMLResponse(_rewrite_title((TEMPLATES_DIR / name).read_text()))


@router.get("/", response_class=HTMLResponse)
def home():
    if not (_config.get("features") or {}).get("tickets"):
        return RedirectResponse("/tasks", status_code=307)
    return _template("index.html")


@router.get("/feed", response_class=HTMLResponse)
def dashboard():
    return _template("index.html")


@router.get("/global", response_class=HTMLResponse)
def global_feed_page():
    return _template("global.html")


@router.get("/reviews", response_class=HTMLResponse)
def reviews_list():
    return _template("reviews.html")


@router.get("/reviews/{repo}/{pr_id}", response_class=HTMLResponse)
def review_detail(repo: str, pr_id: int):
    return _template("review_detail.html")


@router.get("/reviews/{repo}/{pr_id}/discuss", response_class=HTMLResponse)
def review_discuss(repo: str, pr_id: int):
    return _template("review_discuss.html")


@router.get("/reviews/{repo}/{pr_id}/walkthrough/{idx}", response_class=HTMLResponse)
def review_walkthrough_page(repo: str, pr_id: int, idx: int):
    return _template("review_walkthrough.html")


@router.get("/reviews/{repo}/{pr_id}/presentation", response_class=HTMLResponse)
def review_presentation_page(repo: str, pr_id: int):
    return _template("review_presentation.html")


@router.get("/review-tickets/{key}/presentation", response_class=HTMLResponse)
def review_ticket_presentation_page(key: str):
    return _template("ticket_presentation.html")


@router.get("/tickets", response_class=HTMLResponse)
def tickets_page():
    return _template("tickets.html")


@router.get("/tickets/pr", response_class=HTMLResponse)
def tickets_pr_page():
    return _template("tickets.html")


@router.get("/tickets/{key}", response_class=HTMLResponse)
def ticket_detail(key: str):
    return _template("ticket_detail.html")


@router.get("/tickets/{key}/discuss", response_class=HTMLResponse)
def ticket_discuss(key: str):
    return _template("ticket_discuss.html")


@router.get("/tickets/{key}/presentation", response_class=HTMLResponse)
def ticket_presentation_page(key: str):
    return _template("ticket_presentation.html")


@router.get("/tickets2/{key}", response_class=HTMLResponse)
def ticket_detail_v1(key: str):
    return _template("ticket_detail_v1.html")


@router.get("/prd", response_class=HTMLResponse)
def prd_page():
    return _template("prd.html")


@router.get("/today", response_class=HTMLResponse)
def today_page():
    return _template("today.html")


@router.get("/today/work/{key}", response_class=HTMLResponse)
def today_work_page(key: str):
    return _template("today_work.html")


@router.get("/wizard", response_class=HTMLResponse)
def wizard_page():
    return _template("wizard.html")


@router.get("/slack", response_class=HTMLResponse)
def slack_page():
    return _template("slack.html")


@router.get("/slack/app", response_class=HTMLResponse)
def slack_app_page():
    return _template("slack_app.html")


@router.get("/upwork", response_class=HTMLResponse)
def upwork_page():
    return _template("upwork.html")


@router.get("/scheduled", response_class=HTMLResponse)
def scheduled_page():
    return _template("scheduled.html")


@router.get("/autopilot", response_class=HTMLResponse)
def autopilot_page():
    return _template("autopilot.html")


@router.get("/config", response_class=HTMLResponse)
def config_page():
    return _template("config.html")


@router.get("/timesheet", response_class=HTMLResponse)
def timesheet_page():
    return _template("timesheet.html")


@router.get("/billing", response_class=HTMLResponse)
def billing_page():
    return _template("billing.html")


@router.get("/claude", response_class=HTMLResponse)
def claude_page():
    return _template("claude.html")
