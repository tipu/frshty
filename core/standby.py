import os


def standby() -> bool:
    """FRSHTY_STANDBY=1 runs the board and its database only. No worker,
    dispatcher, beat, cron or recurring schedule starts, no model runs, and
    the web app answers only GET, HEAD and OPTIONS requests and no websocket
    but the VNC viewer, so a second copy of an instance shows its tasks and never acts on a
    ticket, a PR or a message that the live copy also acts on."""
    return os.environ.get("FRSHTY_STANDBY", "") == "1"
