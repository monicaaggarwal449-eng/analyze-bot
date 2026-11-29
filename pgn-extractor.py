from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
import io
import json
import logging
import math
import os
from pathlib import Path
import re
import statistics
from typing import Optional
from urllib.parse import urlparse

import chess
import chess.engine
import chess.pgn
import chess.polyglot
from dotenv import load_dotenv
from playwright.async_api import async_playwright
from telethon import TelegramClient, events
from telethon.errors import (
    MessageIdInvalidError,
    MessageNotModifiedError,
    RPCError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.messages import GetBotCallbackAnswerRequest
try:
    from telethon.tl.types import KeyboardButtonUrl
except ImportError:
    KeyboardButtonUrl = None


load_dotenv()


# ---------------------------------------------------------------------------
# Environment variables and logging
# ---------------------------------------------------------------------------

def _parse_int_env(
    name: str,
    default: int,
    min_val: Optional[int] = None,
    max_val: Optional[int] = None,
) -> int:
    raw = os.getenv(name, str(default)).strip()
    try:
        value = int(raw)
    except ValueError:
        return default

    if min_val is not None and value < min_val:
        return min_val
    if max_val is not None and value > max_val:
        return max_val
    return value


def _parse_float_env(
    name: str,
    default: float,
    min_val: Optional[float] = None,
    max_val: Optional[float] = None,
) -> float:
    raw = os.getenv(name, str(default)).strip()
    try:
        value = float(raw)
    except ValueError:
        return default

    if not math.isfinite(value):
        return default
    if min_val is not None and value < min_val:
        return min_val
    if max_val is not None and value > max_val:
        return max_val
    return value


LOG_LEVEL_NAME = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL_NAME, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ccw_game_review")

if LOG_LEVEL_NAME != "DEBUG":
    logging.getLogger("playwright").setLevel(logging.WARNING)
    logging.getLogger("telethon").setLevel(logging.WARNING)


API_ID = _parse_int_env("TG_API_ID", 0)
API_HASH = os.getenv("TG_API_HASH", "").strip()

STOCKFISH_PATH = os.getenv(
    "STOCKFISH_PATH",
    r"C:\Users\hp\Desktop\pgn analyse\stockfish-windows-x86-64-universal.exe",
).strip()

STOCKFISH_DEPTH = _parse_int_env("STOCKFISH_DEPTH", 14, min_val=1, max_val=30)
STOCKFISH_MULTIPV = _parse_int_env("STOCKFISH_MULTIPV", 2, min_val=1, max_val=8)
STOCKFISH_MOVE_TIME_SEC = _parse_float_env(
    "STOCKFISH_MOVE_TIME_SEC", 1.5, min_val=0.05, max_val=60.0
)
STOCKFISH_THREADS = _parse_int_env("STOCKFISH_THREADS", 2, min_val=1, max_val=64)
STOCKFISH_HASH_MB = _parse_int_env("STOCKFISH_HASH_MB", 128, min_val=16, max_val=4096)

STOCKFISH_DEEP_DEPTH = _parse_int_env(
    "STOCKFISH_DEEP_DEPTH", 18, min_val=1, max_val=32
)
STOCKFISH_DEEP_TIME_SEC = _parse_float_env(
    "STOCKFISH_DEEP_TIME_SEC", 2.5, min_val=0.1, max_val=120.0
)

OPENING_BOOK_PATH = os.getenv("OPENING_BOOK_PATH", "").strip()

CCW_ACCURACY_SENSITIVITY = _parse_float_env(
    "CCW_ACCURACY_SENSITIVITY", 2.6, min_val=0.5, max_val=10.0
)
CCW_MIN_MOVES_FOR_ACCURACY = _parse_int_env(
    "CCW_MIN_MOVES_FOR_ACCURACY", 5, min_val=1, max_val=50
)

BRILLIANT_MAX_EP_LOSS = _parse_float_env(
    "BRILLIANT_MAX_EP_LOSS", 0.02, min_val=0.0, max_val=0.25
)
BRILLIANT_MIN_AFTER_EP = _parse_float_env(
    "BRILLIANT_MIN_AFTER_EP", 0.45, min_val=0.0, max_val=0.99
)
BRILLIANT_MAX_BEFORE_EP = _parse_float_env(
    "BRILLIANT_MAX_BEFORE_EP", 0.90, min_val=0.1, max_val=1.0
)

GREAT_EP_GAIN_MIN = _parse_float_env(
    "GREAT_EP_GAIN_MIN", 0.08, min_val=0.01, max_val=0.50
)
GREAT_MAX_EP_LOSS = _parse_float_env(
    "GREAT_MAX_EP_LOSS", 0.02, min_val=0.0, max_val=0.15
)
GREAT_ALT_GAP_MIN = _parse_float_env(
    "GREAT_ALT_GAP_MIN", 0.10, min_val=0.02, max_val=0.50
)

MISS_OPPORTUNITY_EP_MIN = _parse_float_env(
    "MISS_OPPORTUNITY_EP_MIN", 0.68, min_val=0.40, max_val=0.99
)
MISS_EP_DROP_MIN = _parse_float_env(
    "MISS_EP_DROP_MIN", 0.12, min_val=0.03, max_val=0.60
)
MISS_OPPONENT_LOSS_MIN = _parse_float_env(
    "MISS_OPPONENT_LOSS_MIN", 0.08, min_val=0.01, max_val=0.50
)

ANALYSIS_TIMEOUT_SEC = _parse_float_env(
    "ANALYSIS_TIMEOUT_SEC", 300.0, min_val=15.0, max_val=3600.0
)
PROGRESS_INTERVAL_PLIES = _parse_int_env(
    "PROGRESS_INTERVAL_PLIES", 20, min_val=1, max_val=200
)

if not API_ID or not API_HASH:
    raise RuntimeError(
        "TG_API_ID and TG_API_HASH must be set in .env or environment variables."
    )


SESSION_FILE = "session_string.txt"
PERMISSION_FILE = "permissions.json"

OWNER_IDS = {
    7280835311,
    8415364328,
    8635153838,
    8213818198,
}

_ENGINE_EXECUTOR = ThreadPoolExecutor(
    max_workers=2,
    thread_name_prefix="ccw_sf_worker",
)
_CHAT_LOCKS: dict[int, asyncio.Lock] = {}
_ACTIVE_CHAT_ANALYSES: set[int] = set()


def get_chat_lock(chat_id: int) -> asyncio.Lock:
    if chat_id not in _CHAT_LOCKS:
        _CHAT_LOCKS[chat_id] = asyncio.Lock()
    return _CHAT_LOCKS[chat_id]


# ---------------------------------------------------------------------------
# Session and permissions
# ---------------------------------------------------------------------------

def load_session_string() -> str:
    path = Path(SESSION_FILE)
    if path.exists():
        return path.read_text(encoding="utf-8").strip()
    return ""


def save_session_string(session_str: str) -> None:
    if session_str:
        Path(SESSION_FILE).write_text(session_str, encoding="utf-8")


def _default_permissions() -> dict:
    return {
        "enabled": True,
        "sudo_users": {},
        "allowed_groups": {},
    }


def load_permissions() -> dict:
    if not Path(PERMISSION_FILE).exists():
        data = _default_permissions()
        save_permissions(data)
        return data

    try:
        with open(PERMISSION_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)
    except (json.JSONDecodeError, OSError):
        data = _default_permissions()
        save_permissions(data)
        return data

    if not isinstance(data, dict):
        data = _default_permissions()

    data.setdefault("enabled", True)
    data.setdefault("sudo_users", {})
    data.setdefault("allowed_groups", {})

    if not isinstance(data["sudo_users"], dict):
        data["sudo_users"] = {}
    if not isinstance(data["allowed_groups"], dict):
        data["allowed_groups"] = {}

    return data


def save_permissions(data: dict) -> None:
    with open(PERMISSION_FILE, "w", encoding="utf-8") as file:
        json.dump(data, file, indent=4)


permissions = load_permissions()

client = TelegramClient(
    StringSession(load_session_string()),
    API_ID,
    API_HASH,
    connection_retries=10,
    retry_delay=2,
)


def is_command_allowed(event) -> bool:
    if not permissions.get("enabled", True):
        return False

    user_id = event.sender_id
    if user_id in OWNER_IDS:
        return True

    if permissions["sudo_users"].get(str(user_id), False):
        return True

    chat_id = event.chat_id
    if chat_id is not None:
        if permissions["allowed_groups"].get(str(chat_id), False):
            return True

    return False


async def safe_edit_message(
    msg,
    text: str,
    parse_mode: Optional[str] = None,
) -> None:
    if msg is None:
        return

    try:
        await msg.edit(text, parse_mode=parse_mode)
    except MessageNotModifiedError:
        pass
    except MessageIdInvalidError:
        logger.debug(
            "Status message %s no longer exists; skipping edit.",
            getattr(msg, "id", None),
        )
    except RPCError as exc:
        logger.debug("Telegram RPC error while editing status message: %s", exc)
    except Exception as exc:
        logger.debug("Unexpected error while editing status message: %s", exc)


async def safe_delete_message(msg) -> None:
    if msg is None:
        return

    try:
        await msg.delete()
    except Exception as exc:
        logger.debug(
            "Could not delete status message %s: %s",
            getattr(msg, "id", None),
            exc,
        )


async def cleanup_temp_file(file_path: Optional[Path]) -> None:
    if file_path is None:
        return

    try:
        if file_path.exists():
            file_path.unlink()
            logger.debug("Removed temporary file %s", file_path)
    except Exception as exc:
        logger.warning("Failed to clean up temporary file %s: %s", file_path, exc)


# ---------------------------------------------------------------------------
# GameFactory URL resolution and PGN extraction
# ---------------------------------------------------------------------------

_URL_PATTERN = re.compile(r"https?://[^\s<>'\"]+", re.IGNORECASE)
_TELEGRAM_HOSTS = {
    "t.me",
    "www.t.me",
    "telegram.me",
    "www.telegram.me",
    "telegram.dog",
    "www.telegram.dog",
}
_GAMEFACTORY_HOSTS = {
    "gamefactory.app",
    "www.gamefactory.app",
    "gamefactory.io",
    "www.gamefactory.io",
}


def _is_telegram_url(parsed) -> bool:
    host = (parsed.hostname or "").lower()
    return (
        host in _TELEGRAM_HOSTS
        or host.endswith(".t.me")
        or host.endswith(".telegram.me")
    )


def _normalize_and_validate_url(
    url: Optional[str],
    *,
    require_game_hint: bool = False,
) -> Optional[str]:
    if not url or not isinstance(url, str):
        return None

    cleaned = url.strip().rstrip(").,]>\"'")
    try:
        parsed = urlparse(cleaned)
    except Exception:
        return None

    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None

    host = (parsed.hostname or "").lower()
    if not host:
        return None

    if _is_telegram_url(parsed):
        logger.debug("Ignoring Telegram link as non-scrapable game URL: %s", cleaned)
        return None

    if cleaned.lower().endswith("?start=") or cleaned.lower().endswith("&start="):
        logger.debug("Ignoring empty start parameter URL: %s", cleaned)
        return None

    is_known_gf = host in _GAMEFACTORY_HOSTS or any(
        host.endswith(f".{h}") for h in ("gamefactory.app", "gamefactory.io")
    )
    if require_game_hint and not is_known_gf:
        combined = f"{host}{parsed.path}".lower()
        if not any(
            token in combined
            for token in ("gamefactory", "/game", "chess", "pgn", "board", "match")
        ):
            return None

    return cleaned


def _extract_url_from_text(text: Optional[str]) -> Optional[str]:
    if not text:
        return None

    for match in _URL_PATTERN.findall(text):
        candidate = _normalize_and_validate_url(match, require_game_hint=False)
        if candidate:
            return candidate

    return None


def _escape_pgn_header_value(value: str) -> str:
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\r", " ")
        .replace("\n", " ")
    )


async def scrape_pgn_from_url(url: str) -> str:
    validated = _normalize_and_validate_url(url, require_game_hint=False)
    if not validated:
        raise ValueError(f"Not a valid GameFactory game URL: {url}")

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )

        try:
            page = await browser.new_page()
            await page.goto(
                validated,
                wait_until="domcontentloaded",
                timeout=30000,
            )
            await page.wait_for_selector(
                ".notation table",
                state="attached",
                timeout=30000,
            )

            try:
                await page.wait_for_selector(
                    ".notation table tr td",
                    state="attached",
                    timeout=6000,
                )
            except Exception:
                logger.debug(
                    "No move rows attached yet on %s; checking table content.",
                    validated,
                )

            rows = await page.query_selector_all(".notation table tr")
            result = "*"
            moves: list[str] = []

            for row in rows:
                row_class = await row.get_attribute("class") or ""

                if "result-row" in row_class:
                    text = (await row.inner_text()).lower()

                    if (
                        "blacks win" in text
                        or "black wins" in text
                        or "0-1" in text
                    ):
                        result = "0-1"
                    elif (
                        "whites win" in text
                        or "white wins" in text
                        or "1-0" in text
                    ):
                        result = "1-0"
                    elif (
                        "draw" in text
                        or "1/2-1/2" in text
                        or "½-½" in text
                    ):
                        result = "1/2-1/2"
                    continue

                cells = await row.query_selector_all("td")
                if len(cells) < 3:
                    continue

                ply = (await cells[0].inner_text()).strip()
                white = (await cells[1].inner_text()).strip()
                black = (await cells[2].inner_text()).strip()

                white = white.replace("o-o-o", "O-O-O").replace("o-o", "O-O")
                black = black.replace("o-o-o", "O-O-O").replace("o-o", "O-O")

                if white and black:
                    moves.append(f"{ply} {white} {black}")
                elif white:
                    moves.append(f"{ply} {white}")

            players = await page.query_selector_all(".player-info .username")
            white_name = "White"
            black_name = "Black"

            if len(players) >= 2:
                black_name = (await players[0].inner_text()).strip() or "Black"
                white_name = (await players[1].inner_text()).strip() or "White"

            ratings = await page.query_selector_all(".rating-badge")
            white_rating = "?"
            black_rating = "?"

            if len(ratings) >= 2:
                black_rating = (await ratings[0].inner_text()).strip() or "?"
                white_rating = (await ratings[1].inner_text()).strip() or "?"

            if not moves:
                raise ValueError(
                    "No chess moves found in the GameFactory notation table."
                )

            moves_section = f"{' '.join(moves)} {result}".strip()

            pgn_lines = [
                '[Event "CCW Chess"]',
                '[Site "GameFactory"]',
                f'[White "{_escape_pgn_header_value(white_name)}"]',
                f'[Black "{_escape_pgn_header_value(black_name)}"]',
                f'[WhiteElo "{_escape_pgn_header_value(white_rating)}"]',
                f'[BlackElo "{_escape_pgn_header_value(black_rating)}"]',
                f'[Result "{result}"]',
                "",
                moves_section,
            ]

            return "\n".join(pgn_lines)
        finally:
            await browser.close()


async def resolve_game_url_from_message(chat_id: int, message) -> Optional[str]:
    if message is None:
        logger.debug("Message is None when resolving game URL.")
        return None

    text_url = _extract_url_from_text(
        getattr(message, "raw_text", None)
        or getattr(message, "message", None)
    )
    if text_url:
        logger.debug("Extracted URL from message text: %s", text_url)
        return text_url

    media = getattr(message, "media", None)
    webpage = getattr(media, "webpage", None) if media is not None else None
    webpage_url = _normalize_and_validate_url(
        getattr(webpage, "url", None),
        require_game_hint=True,
    )
    if webpage_url:
        logger.debug("Extracted game URL from webpage preview: %s", webpage_url)
        return webpage_url

    buttons = getattr(message, "buttons", None)
    if buttons:
        for row in buttons:
            for button in row:
                button_url = _normalize_and_validate_url(
                    getattr(button, "url", None),
                    require_game_hint=False,
                )
                if button_url:
                    return button_url

    reply_markup = getattr(message, "reply_markup", None)
    rows = getattr(reply_markup, "rows", None) if reply_markup is not None else None
    if rows:
        for row in rows:
            for btn in getattr(row, "buttons", None) or []:
                if KeyboardButtonUrl is not None and isinstance(btn, KeyboardButtonUrl):
                    btn_url = _normalize_and_validate_url(
                        getattr(btn, "url", None),
                        require_game_hint=False,
                    )
                    if btn_url:
                        return btn_url

    if getattr(message, "game", None) is not None or media is not None:
        try:
            callback_result = await client(
                GetBotCallbackAnswerRequest(
                    peer=chat_id,
                    msg_id=message.id,
                    game=True,
                )
            )
            callback_url = _normalize_and_validate_url(
                getattr(callback_result, "url", None),
                require_game_hint=False,
            )
            if callback_url:
                logger.debug("Extracted game URL from game callback: %s", callback_url)
                return callback_url
        except Exception as exc:
            logger.debug(
                "Callback game URL lookup failed for message %s: %s",
                message.id,
                exc,
            )

    logger.debug(
        "Message %s in chat %s did not contain a valid game URL.",
        getattr(message, "id", None),
        chat_id,
    )
    return None


async def get_pgn_for_analysis(event) -> tuple[str, Optional[int]]:
    if event.is_reply:
        reply = await event.get_reply_message()
        if reply is None:
            raise ValueError("Replied message could not be loaded.")

        url = await resolve_game_url_from_message(event.chat_id, reply)
        if url:
            try:
                return await scrape_pgn_from_url(url), reply.id
            except Exception as exc:
                logger.warning("Failed scraping game URL %s: %s", url, exc)
                raise ValueError(
                    f"Failed to extract PGN from the replied game: {exc}"
                ) from exc

        logger.info(
            "Replied message %s is not a direct game link; scanning recent messages.",
            reply.id,
        )

    last_error: Optional[str] = None

    async for message in client.iter_messages(event.chat_id, limit=40):
        url = await resolve_game_url_from_message(event.chat_id, message)
        if not url:
            continue

        try:
            pgn_text = await scrape_pgn_from_url(url)
            if pgn_text.strip():
                return pgn_text, message.id
        except Exception as exc:
            last_error = str(exc)
            logger.warning(
                "Skipping candidate game message %s (%s): %s",
                message.id,
                url,
                exc,
            )

    if event.is_reply:
        detail = f" ({last_error})" if last_error else ""
        raise ValueError(
            "The replied message is not a valid GameFactory game, "
            f"and no recent valid game was found{detail}."
        )

    raise ValueError(
        "No valid GameFactory game found in recent messages. "
        "Reply to a GameFactory game message or share its game link."
    )


# ---------------------------------------------------------------------------
# PGN parsing and validation
# ---------------------------------------------------------------------------

@dataclass
class ParsedGame:
    headers: dict[str, str]
    moves: list[tuple[chess.Board, chess.Move]]
    final_board: chess.Board
    result: str
    sanitized_pgn: str
    ply_count: int
    is_checkmate: bool
    termination_reason: str


def _infer_result(board: chess.Board, raw_header_result: str) -> tuple[str, str]:
    if board.is_checkmate():
        winner_result = "0-1" if board.turn == chess.WHITE else "1-0"
        return winner_result, "checkmate"

    if board.is_stalemate():
        return "1/2-1/2", "stalemate"

    if board.is_insufficient_material():
        return "1/2-1/2", "insufficient material"

    if board.is_seventyfive_moves():
        return "1/2-1/2", "seventy-five-move rule"

    if board.is_fivefold_repetition():
        return "1/2-1/2", "fivefold repetition"

    if raw_header_result in {"1-0", "0-1", "1/2-1/2"}:
        return raw_header_result, "PGN header"

    return "*", "unfinished"


def parse_and_validate_pgn(pgn_text: str) -> ParsedGame:
    if not pgn_text or not pgn_text.strip():
        raise ValueError("PGN content is empty.")

    game = chess.pgn.read_game(io.StringIO(pgn_text))
    if game is None:
        raise ValueError("Unable to parse the PGN structure.")

    if game.errors:
        details = "; ".join(str(error) for error in game.errors[:3])
        raise ValueError(f"PGN contains parsing errors: {details}")

    board = game.board()
    move_pairs: list[tuple[chess.Board, chess.Move]] = []

    for move in game.mainline_moves():
        if move not in board.legal_moves:
            raise ValueError(
                f"Illegal or corrupt move in PGN: {move.uci()} on FEN {board.fen()}"
            )

        move_pairs.append((board.copy(), move))
        board.push(move)

    if not move_pairs:
        raise ValueError("PGN contains no legal moves.")

    raw_result = game.headers.get("Result", "*").strip()
    result, termination_reason = _infer_result(board, raw_result)

    headers = {
        "Event": game.headers.get("Event", "CCW Chess"),
        "Site": game.headers.get("Site", "GameFactory"),
        "White": game.headers.get("White", "White"),
        "Black": game.headers.get("Black", "Black"),
        "WhiteElo": game.headers.get("WhiteElo", "?"),
        "BlackElo": game.headers.get("BlackElo", "?"),
        "Result": result,
    }

    game.headers["Result"] = result

    exporter = chess.pgn.StringExporter(
        headers=True,
        variations=False,
        comments=False,
    )
    sanitized_pgn = game.accept(exporter)

    return ParsedGame(
        headers=headers,
        moves=move_pairs,
        final_board=board,
        result=result,
        sanitized_pgn=sanitized_pgn,
        ply_count=len(move_pairs),
        is_checkmate=board.is_checkmate(),
        termination_reason=termination_reason,
    )


def _parse_elo(raw_elo: Optional[str]) -> Optional[int]:
    if not raw_elo:
        return None

    match = re.search(r"\d{3,4}", str(raw_elo))
    if not match:
        return None

    value = int(match.group(0))
    return value if 500 <= value <= 3600 else None


# ---------------------------------------------------------------------------
# Expected Points, WDL, and perspective conversion
# ---------------------------------------------------------------------------

@dataclass
class PositionEval:
    score_cp: Optional[int]
    mate_in: Optional[int]
    white_win_prob: float
    white_draw_prob: float
    white_expected_points: float
    best_move: Optional[chess.Move]
    pv_san: list[str]
    alt_moves_ep: dict[str, float] = field(default_factory=dict)
    depth: int = 0
    source: str = "local-engine"

    def expected_points_for(self, color: chess.Color) -> float:
        if color == chess.WHITE:
            return max(0.0, min(1.0, self.white_expected_points))
        return max(0.0, min(1.0, 1.0 - self.white_expected_points))


def eval_to_white_win_prob(
    score_cp: Optional[int],
    mate_in: Optional[int],
    elo: Optional[int] = None,
) -> float:
    if mate_in is not None:
        if mate_in > 0:
            return 0.995
        if mate_in < 0:
            return 0.005
        return 0.5

    if score_cp is None:
        return 0.5

    scale_cp = 400.0
    if elo is not None:
        clamped_elo = max(1000, min(2800, elo))
        scale_cp = 450.0 - ((clamped_elo - 1500) * 0.05)
        scale_cp = max(320.0, min(520.0, scale_cp))

    clamped_cp = max(-5000, min(5000, score_cp))
    return 1.0 / (1.0 + (10.0 ** (-clamped_cp / scale_cp)))


def _fallback_wdl_from_white_eval(
    score_cp: Optional[int],
    mate_in: Optional[int],
    elo: Optional[int] = None,
) -> tuple[float, float, float]:
    if mate_in is not None:
        if mate_in > 0:
            return 0.995, 0.005, 0.9975
        if mate_in < 0:
            return 0.005, 0.005, 0.0075
        return 0.5, 0.0, 0.5

    win_raw = eval_to_white_win_prob(score_cp, None, elo=elo)
    cp_abs = abs(score_cp) if score_cp is not None else 0

    draw_base = 0.35 * math.exp(-((cp_abs / 180.0) ** 2))
    if elo is not None:
        elo_factor = max(0.75, min(1.25, 1.0 + ((elo - 1900) / 2500.0)))
        draw_base = max(0.02, min(0.45, draw_base * elo_factor))

    max_draw = max(0.0, 1.0 - abs(win_raw - 0.5) * 1.6)
    draw_weight = min(draw_base, max_draw)

    win_weight = max(
        0.0,
        min(
            1.0 - draw_weight,
            win_raw * (1.0 - draw_weight * 0.5),
        ),
    )

    expected_points = max(
        0.0,
        min(1.0, win_weight + 0.5 * draw_weight),
    )
    return win_weight, draw_weight, expected_points


def _pov_to_white_eval(
    pov: chess.engine.PovScore,
    ply: int,
    elo: Optional[int] = None,
) -> tuple[Optional[int], Optional[int], float, float, float]:
    white_pov = pov.white()
    mate_in: Optional[int] = None
    score_cp: Optional[int] = None

    if white_pov.is_mate():
        mate_value = white_pov.mate()
        mate_in = int(mate_value) if mate_value is not None else None

        if mate_in is None or mate_in == 0:
            score_cp = 0
        else:
            score_cp = 100000 if mate_in > 0 else -100000
    else:
        centipawns = white_pov.score(mate_score=100000)
        score_cp = int(centipawns) if centipawns is not None else None

    wdl_object = None
    wdl_model_class = getattr(chess.engine, "WdlModel", None)

    if wdl_model_class is not None:
        for model_name in ("STOCKFISH", "CP"):
            model = getattr(wdl_model_class, model_name, None)
            if model is None:
                continue

            try:
                wdl_object = pov.wdl(model=model, ply=ply)
                break
            except TypeError:
                try:
                    wdl_object = pov.wdl(model=model)
                    break
                except Exception:
                    continue
            except Exception:
                continue

    if wdl_object is not None:
        try:
            white_wdl = wdl_object.white()
            total = float(
                white_wdl.wins + white_wdl.draws + white_wdl.losses
            )

            if total > 0:
                win_weight = float(white_wdl.wins) / total
                draw_weight = float(white_wdl.draws) / total
                expected_points = max(
                    0.0,
                    min(1.0, win_weight + 0.5 * draw_weight),
                )
                return (
                    score_cp,
                    mate_in,
                    win_weight,
                    draw_weight,
                    expected_points,
                )
        except Exception as exc:
            logger.debug("WDL extraction fallback triggered: %s", exc)

    win_weight, draw_weight, expected_points = _fallback_wdl_from_white_eval(
        score_cp,
        mate_in,
        elo=elo,
    )
    return score_cp, mate_in, win_weight, draw_weight, expected_points


def _to_mover_cp(
    score_cp: Optional[int],
    mate_in: Optional[int],
    mover: chess.Color,
) -> Optional[int]:
    if mate_in is not None or score_cp is None:
        return None

    signed_score = score_cp if mover == chess.WHITE else -score_cp
    return max(-5000, min(5000, signed_score))


# ---------------------------------------------------------------------------
# Move classification and sacrifice verification
# ---------------------------------------------------------------------------

@dataclass
class ClassificationConfig:
    best_ep_tolerance: float = 0.002
    best_cp_tolerance: int = 8
    excellent_ep_max: float = 0.02
    good_ep_max: float = 0.05
    inaccuracy_ep_max: float = 0.10
    mistake_ep_max: float = 0.20

    brilliant_max_ep_loss: float = BRILLIANT_MAX_EP_LOSS
    brilliant_min_after_ep: float = BRILLIANT_MIN_AFTER_EP
    brilliant_max_before_ep: float = BRILLIANT_MAX_BEFORE_EP

    great_ep_gain_min: float = GREAT_EP_GAIN_MIN
    great_max_ep_loss: float = GREAT_MAX_EP_LOSS
    great_alt_gap_min: float = GREAT_ALT_GAP_MIN

    miss_opportunity_ep_min: float = MISS_OPPORTUNITY_EP_MIN
    miss_ep_drop_min: float = MISS_EP_DROP_MIN
    miss_opponent_loss_min: float = MISS_OPPONENT_LOSS_MIN


@dataclass
class OfferedPiece:
    square: chess.Square
    piece_type: chess.PieceType
    piece_name: str
    net_loss: int
    is_exchange_sacrifice: bool
    capture_moves: tuple[chess.Move, ...]


@dataclass
class SacrificeDiagnosis:
    is_genuine_sacrifice: bool
    is_exchange_sacrifice: bool
    is_immediately_capturable: bool
    opponent_should_accept: bool
    piece_sacrificed: Optional[str]
    material_offered: int
    accepted_best_ep: Optional[float]
    declined_ep: Optional[float]
    reason: str


@dataclass
class ClassifiedMove:
    ply_index: int
    move_number: int
    mover: chess.Color
    san: str
    uci: str
    label: str
    tg_symbol: str
    pgn_nag: Optional[int]
    ep_before: float
    ep_after: float
    best_ep: float
    ep_loss: float
    cp_loss: Optional[int]
    best_move_san: Optional[str]
    best_line_san: str
    is_forced: bool
    is_critical: bool
    phase: str
    reason: str
    sacrifice_info: Optional[SacrificeDiagnosis] = None


_TG_SYMBOLS: dict[str, str] = {
    "Brilliant": "!!",
    "Great": "!",
    "Best": "⭐",
    "Excellent": "👍",
    "Good": "✓",
    "Book": "📖",
    "Inaccuracy": "?!",
    "Mistake": "?",
    "Miss": "❌",
    "Blunder": "??",
    "Forced": "➡️",
}

_PGN_NAGS: dict[str, int] = {
    "Brilliant": 3,
    "Great": 1,
    "Inaccuracy": 6,
    "Mistake": 2,
    "Blunder": 4,
}

_PIECE_VALUES: dict[chess.PieceType, int] = {
    chess.PAWN: 1,
    chess.KNIGHT: 3,
    chess.BISHOP: 3,
    chess.ROOK: 5,
    chess.QUEEN: 9,
}

_PIECE_NAMES: dict[chess.PieceType, str] = {
    chess.PAWN: "Pawn",
    chess.KNIGHT: "Knight",
    chess.BISHOP: "Bishop",
    chess.ROOK: "Rook",
    chess.QUEEN: "Queen",
}


def _material_balance_for(board: chess.Board, color: chess.Color) -> int:
    total = 0
    for pc in board.piece_map().values():
        val = _PIECE_VALUES.get(pc.piece_type, 0)
        total += val if pc.color == color else -val
    return total


def detect_game_phase(
    board_before: chess.Board,
    ply_index: int,
    total_plies: int,
) -> str:
    pieces = board_before.piece_map()
    non_king_non_pawn = 0
    queens = 0
    developed_minors = 0

    for square, piece in pieces.items():
        if piece.piece_type in (
            chess.KNIGHT,
            chess.BISHOP,
            chess.ROOK,
            chess.QUEEN,
        ):
            non_king_non_pawn += 1

        if piece.piece_type == chess.QUEEN:
            queens += 1

        if piece.piece_type in (chess.KNIGHT, chess.BISHOP):
            if piece.color == chess.WHITE and chess.square_rank(square) > 0:
                developed_minors += 1
            elif piece.color == chess.BLACK and chess.square_rank(square) < 7:
                developed_minors += 1

    if non_king_non_pawn <= 6 or (
        queens == 0 and non_king_non_pawn <= 8
    ):
        return "Endgame"

    has_castling_rights = bool(board_before.castling_rights)
    if ply_index < 24 and (developed_minors < 6 or has_castling_rights):
        return "Opening"

    return "Middlegame"


def _is_opening_book_move(
    board_before: chess.Board,
    move: chess.Move,
    book_reader: Optional[chess.polyglot.MemoryMappedReader],
) -> bool:
    if book_reader is None:
        return False

    try:
        return any(
            entry.move == move
            for entry in book_reader.find_all(board_before)
        )
    except Exception as exc:
        logger.debug("Opening book lookup failed: %s", exc)
        return False


def _exchange_balance(
    board: chess.Board,
    target_sq: chess.Square,
    defender: chess.Color,
) -> int:
    """
    Static/minimax legal capture sequence on `target_sq` from `defender`'s perspective.
    Returns net material change for `defender` (negative means `defender` loses material).
    """
    sim = board.copy()
    initial_mat = _material_balance_for(sim, defender)

    def _recurse(b: chess.Board, first_ply: bool = False) -> int:
        captures = [
            m
            for m in b.legal_moves
            if m.to_square == target_sq and b.is_capture(m)
        ]
        if not captures:
            return _material_balance_for(b, defender) - initial_mat

        captures.sort(
            key=lambda m: _PIECE_VALUES.get(
                b.piece_at(m.from_square).piece_type
                if b.piece_at(m.from_square)
                else chess.PAWN,
                0,
            )
        )
        best_cap = captures[0]
        b.push(best_cap)
        score = _recurse(b, first_ply=False)
        b.pop()

        if first_ply:
            return score

        stand_pat = _material_balance_for(b, defender) - initial_mat
        if b.turn == defender:
            return max(stand_pat, score)
        return min(stand_pat, score)

    return _recurse(sim, first_ply=True)


def _sacrifice_offers(
    board_before: chess.Board,
    move: chess.Move,
    mover: chess.Color,
) -> list[OfferedPiece]:
    """
    Examines all legally capturable non-pawn pieces of `mover` after `move` is played,
    capturing direct sacrifices, discovered sacrifices, quiet sacrifices, pawn/king
    moves unprotecting a piece, and exchange sacrifices.
    """
    after_board = board_before.copy()
    after_board.push(move)

    captured_on_move = board_before.piece_at(move.to_square)
    gain_on_move = (
        _PIECE_VALUES.get(captured_on_move.piece_type, 0)
        if captured_on_move is not None and captured_on_move.color != mover
        else 0
    )

    offers: list[OfferedPiece] = []
    for sq, piece in after_board.piece_map().items():
        if piece.color != mover or piece.piece_type in (chess.PAWN, chess.KING):
            continue

        cap_moves = tuple(
            m
            for m in after_board.legal_moves
            if m.to_square == sq and after_board.is_capture(m)
        )
        if not cap_moves:
            continue

        # Skip pieces that were already hanging with the same or worse static loss before `move`,
        # unless `move` itself moved this piece or uncovered/unprotected it.
        was_capturable_before = any(
            m.to_square == sq and board_before.is_capture(m)
            for m in board_before.legal_moves
        )
        before_see_loss = (
            -_exchange_balance(board_before, sq, mover)
            if was_capturable_before
            else 0
        )

        see_delta = _exchange_balance(after_board, sq, mover)
        net_loss = -(see_delta + gain_on_move)

        if sq != move.to_square and was_capturable_before and net_loss <= before_see_loss:
            continue

        is_exchange_sac = (
            piece.piece_type == chess.ROOK
            and gain_on_move == 3
            and net_loss >= 2
        )
        if net_loss >= 2 or is_exchange_sac:
            offers.append(
                OfferedPiece(
                    square=sq,
                    piece_type=piece.piece_type,
                    piece_name=_PIECE_NAMES[piece.piece_type],
                    net_loss=max(1, net_loss),
                    is_exchange_sacrifice=is_exchange_sac,
                    capture_moves=cap_moves,
                )
            )

    offers.sort(key=lambda o: o.net_loss, reverse=True)
    return offers


def _rating_brilliant_tolerances(
    elo: Optional[int],
    cfg: ClassificationConfig,
) -> tuple[float, float, float]:
    if elo is None:
        return (
            cfg.brilliant_max_ep_loss,
            cfg.brilliant_min_after_ep,
            cfg.brilliant_max_before_ep,
        )
    if elo < 1200:
        return (
            min(0.05, cfg.brilliant_max_ep_loss + 0.02),
            max(0.38, cfg.brilliant_min_after_ep - 0.07),
            min(0.93, cfg.brilliant_max_before_ep + 0.03),
        )
    if elo < 1800:
        return (
            min(0.035, cfg.brilliant_max_ep_loss + 0.01),
            max(0.42, cfg.brilliant_min_after_ep - 0.03),
            cfg.brilliant_max_before_ep,
        )
    return (
        cfg.brilliant_max_ep_loss,
        cfg.brilliant_min_after_ep,
        cfg.brilliant_max_before_ep,
    )


async def verify_brilliant(
    board_before: chess.Board,
    move: chess.Move,
    before_eval: PositionEval,
    after_eval: PositionEval,
    played_move_eval: Optional[PositionEval],
    mover: chess.Color,
    mover_elo: Optional[int],
    cfg: ClassificationConfig,
    engine_session: "EngineReviewSession",
    loop: asyncio.AbstractEventLoop,
) -> tuple[bool, SacrificeDiagnosis, str]:
    offers = _sacrifice_offers(board_before, move, mover)
    if not offers:
        diag = SacrificeDiagnosis(
            is_genuine_sacrifice=False,
            is_exchange_sacrifice=False,
            is_immediately_capturable=False,
            opponent_should_accept=False,
            piece_sacrificed=None,
            material_offered=0,
            accepted_best_ep=None,
            declined_ep=None,
            reason="Not a genuine sacrifice (no piece offered for net material loss).",
        )
        return False, diag, diag.reason

    primary = offers[0]
    max_ep_loss, min_after_ep, max_before_ep = _rating_brilliant_tolerances(
        mover_elo, cfg
    )

    ep_before = before_eval.expected_points_for(mover)
    if ep_before >= max_before_ep:
        diag = SacrificeDiagnosis(
            is_genuine_sacrifice=True,
            is_exchange_sacrifice=primary.is_exchange_sacrifice,
            is_immediately_capturable=True,
            opponent_should_accept=False,
            piece_sacrificed=primary.piece_name,
            material_offered=primary.net_loss,
            accepted_best_ep=None,
            declined_ep=None,
            reason=(
                f"Player was already overwhelmingly winning "
                f"(EP before {ep_before:.2f} >= {max_before_ep:.2f})."
            ),
        )
        return False, diag, diag.reason

    deep_before = await engine_session.analyse_fen(
        loop,
        board_before.fen(),
        label="brilliant deep before",
        multipv=max(2, STOCKFISH_MULTIPV),
        depth_override=STOCKFISH_DEEP_DEPTH,
        time_override=STOCKFISH_DEEP_TIME_SEC,
    )
    deep_played = await engine_session.analyse_fen(
        loop,
        board_before.fen(),
        label="brilliant deep played",
        multipv=1,
        depth_override=STOCKFISH_DEEP_DEPTH,
        time_override=STOCKFISH_DEEP_TIME_SEC,
        root_moves=[move],
    )

    best_ep = max(
        deep_before.expected_points_for(mover),
        deep_played.expected_points_for(mover),
    )
    ep_after = deep_played.expected_points_for(mover)
    ep_loss = max(0.0, best_ep - ep_after)

    if ep_loss > max_ep_loss:
        diag = SacrificeDiagnosis(
            is_genuine_sacrifice=True,
            is_exchange_sacrifice=primary.is_exchange_sacrifice,
            is_immediately_capturable=True,
            opponent_should_accept=True,
            piece_sacrificed=primary.piece_name,
            material_offered=primary.net_loss,
            accepted_best_ep=round(ep_after, 4),
            declined_ep=round(ep_after, 4),
            reason=(
                f"Played move is not close enough to best at deep search "
                f"(EP loss {ep_loss:.3f} > {max_ep_loss:.3f})."
            ),
        )
        return False, diag, diag.reason

    if ep_after < min_after_ep:
        diag = SacrificeDiagnosis(
            is_genuine_sacrifice=True,
            is_exchange_sacrifice=primary.is_exchange_sacrifice,
            is_immediately_capturable=True,
            opponent_should_accept=True,
            piece_sacrificed=primary.piece_name,
            material_offered=primary.net_loss,
            accepted_best_ep=round(ep_after, 4),
            declined_ep=round(ep_after, 4),
            reason=(
                f"Resulting position after sacrifice is below threshold "
                f"(EP after {ep_after:.2f} < {min_after_ep:.2f})."
            ),
        )
        return False, diag, diag.reason

    other_eps = [
        ep for u, ep in deep_before.alt_moves_ep.items() if u != move.uci()
    ]
    if other_eps and max(other_eps) >= 0.88 and (ep_after - max(other_eps)) < 0.03:
        diag = SacrificeDiagnosis(
            is_genuine_sacrifice=True,
            is_exchange_sacrifice=primary.is_exchange_sacrifice,
            is_immediately_capturable=True,
            opponent_should_accept=False,
            piece_sacrificed=primary.piece_name,
            material_offered=primary.net_loss,
            accepted_best_ep=round(ep_after, 4),
            declined_ep=round(ep_after, 4),
            reason="Multiple routine alternatives already maintain a decisive advantage.",
        )
        return False, diag, diag.reason

    child = board_before.copy()
    child.push(move)
    accept_moves = list({cap for off in offers for cap in off.capture_moves})
    accept_set = {m.uci() for m in accept_moves}
    decline_moves = [m for m in child.legal_moves if m.uci() not in accept_set]

    accepted_eval = await engine_session.analyse_fen(
        loop,
        child.fen(),
        label="brilliant deep accepted",
        multipv=1,
        depth_override=STOCKFISH_DEEP_DEPTH,
        time_override=STOCKFISH_DEEP_TIME_SEC,
        root_moves=accept_moves,
    )
    accepted_mover_ep = accepted_eval.expected_points_for(mover)

    if decline_moves:
        declined_eval = await engine_session.analyse_fen(
            loop,
            child.fen(),
            label="brilliant deep declined",
            multipv=1,
            depth_override=STOCKFISH_DEEP_DEPTH,
            time_override=STOCKFISH_DEEP_TIME_SEC,
            root_moves=decline_moves,
        )
        declined_mover_ep = declined_eval.expected_points_for(mover)
    else:
        declined_mover_ep = accepted_mover_ep

    if accepted_mover_ep < min_after_ep or declined_mover_ep < min_after_ep:
        diag = SacrificeDiagnosis(
            is_genuine_sacrifice=True,
            is_exchange_sacrifice=primary.is_exchange_sacrifice,
            is_immediately_capturable=True,
            opponent_should_accept=True,
            piece_sacrificed=primary.piece_name,
            material_offered=primary.net_loss,
            accepted_best_ep=round(accepted_mover_ep, 4),
            declined_ep=round(declined_mover_ep, 4),
            reason=(
                f"Engine refutation found when "
                f"{'accepted' if accepted_mover_ep < min_after_ep else 'declined'} "
                f"(accepted EP {accepted_mover_ep:.2f}, declined EP {declined_mover_ep:.2f})."
            ),
        )
        return False, diag, diag.reason

    opp_should_accept = (declined_mover_ep - accepted_mover_ep) >= 0.03
    detail = (
        f"Verified {'exchange ' if primary.is_exchange_sacrifice else ''}"
        f"{primary.piece_name.lower()} sacrifice "
        f"(accepted EP {accepted_mover_ep:.2f}, declined EP {declined_mover_ep:.2f}, "
        f"EP {ep_before:.2f} -> {ep_after:.2f})."
    )
    diag = SacrificeDiagnosis(
        is_genuine_sacrifice=True,
        is_exchange_sacrifice=primary.is_exchange_sacrifice,
        is_immediately_capturable=True,
        opponent_should_accept=opp_should_accept,
        piece_sacrificed=primary.piece_name,
        material_offered=primary.net_loss,
        accepted_best_ep=round(accepted_mover_ep, 4),
        declined_ep=round(declined_mover_ep, 4),
        reason=detail,
    )
    return True, diag, detail


def _evaluate_great_move(
    board_before: chess.Board,
    move: chess.Move,
    before_eval: PositionEval,
    after_eval: PositionEval,
    played_move_eval: Optional[PositionEval],
    mover: chess.Color,
    ep_loss: float,
    cfg: ClassificationConfig,
) -> tuple[bool, Optional[str]]:
    if ep_loss > cfg.great_max_ep_loss or len(list(board_before.legal_moves)) <= 1:
        return False, None
    ep_before = before_eval.expected_points_for(mover)
    effective_after = played_move_eval if played_move_eval is not None else after_eval
    ep_after = effective_after.expected_points_for(mover)
    ep_swing = ep_after - ep_before

    if before_eval.alt_moves_ep:
        other_eps = [ep for u, ep in before_eval.alt_moves_ep.items() if u != move.uci()]
        if other_eps:
            best_alt_ep = max(other_eps)
            if (ep_after - best_alt_ep) >= cfg.great_alt_gap_min and ep_after >= 0.52:
                return (
                    True,
                    f"Standout choice over alternatives (beat next best by {(ep_after - best_alt_ep):.2f} EP).",
                )

    if ep_before < 0.58 and ep_after >= 0.68 and ep_swing >= cfg.great_ep_gain_min:
        return (
            True,
            f"Converted balanced/unclear position into a strong advantage (EP {ep_before:.2f} -> {ep_after:.2f}).",
        )

    if ep_before <= 0.38 and ep_after >= 0.48 and ep_swing >= cfg.great_ep_gain_min:
        return (
            True,
            f"Crucial defensive save from a difficult position (EP {ep_before:.2f} -> {ep_after:.2f}).",
        )

    if abs(ep_swing) >= (cfg.great_ep_gain_min + 0.04) and ep_after >= 0.55:
        return (
            True,
            f"High-impact tactical/positional shift (EP {ep_before:.2f} -> {ep_after:.2f}).",
        )

    return False, None


def _is_missed_win_or_opportunity(
    prev_move: Optional[ClassifiedMove],
    before_eval: PositionEval,
    after_eval: PositionEval,
    played_move_eval: Optional[PositionEval],
    mover: chess.Color,
    ep_loss: float,
    cfg: ClassificationConfig,
) -> bool:
    if ep_loss < cfg.miss_ep_drop_min:
        return False
    ep_before = before_eval.expected_points_for(mover)
    effective_after = played_move_eval if played_move_eval is not None else after_eval
    ep_after = effective_after.expected_points_for(mover)
    if ep_before < cfg.miss_opportunity_ep_min or (ep_before - ep_after) < cfg.miss_ep_drop_min:
        return False
    opp_slipped = prev_move is not None and prev_move.ep_loss >= cfg.miss_opponent_loss_min
    return opp_slipped or ep_before >= 0.78


def classify_move(
    ply_index: int,
    total_plies: int,
    board_before: chess.Board,
    move: chess.Move,
    before_eval: PositionEval,
    after_eval: PositionEval,
    played_move_eval: Optional[PositionEval] = None,
    prev_move: Optional[ClassifiedMove] = None,
    book_reader: Optional[chess.polyglot.MemoryMappedReader] = None,
    cfg: Optional[ClassificationConfig] = None,
) -> ClassifiedMove:
    config = cfg or ClassificationConfig()
    mover = board_before.turn
    move_number = (ply_index // 2) + 1
    san = board_before.san(move)
    uci = move.uci()
    phase = detect_game_phase(board_before, ply_index, total_plies)

    effective_after = played_move_eval if played_move_eval is not None else after_eval
    ep_before = before_eval.expected_points_for(mover)
    ep_after = effective_after.expected_points_for(mover)

    best_ep = ep_before
    if before_eval.best_move == move:
        best_ep = max(ep_before, ep_after)
    elif uci in before_eval.alt_moves_ep:
        best_ep = max(ep_before, before_eval.alt_moves_ep[uci])

    ep_loss = max(0.0, round(best_ep - ep_after, 4))
    cp_before = _to_mover_cp(before_eval.score_cp, before_eval.mate_in, mover)
    cp_after = _to_mover_cp(effective_after.score_cp, effective_after.mate_in, mover)
    cp_loss = (
        max(0, cp_before - cp_after)
        if (cp_before is not None and cp_after is not None)
        else None
    )

    best_move_san = (
        board_before.san(before_eval.best_move)
        if before_eval.best_move and before_eval.best_move in board_before.legal_moves
        else None
    )
    best_line_san = (
        " ".join(before_eval.pv_san[:5]) if before_eval.pv_san else (best_move_san or "-")
    )
    is_forced = len(list(board_before.legal_moves)) == 1

    def _build(
        label: str,
        is_critical: bool,
        reason: str,
        sac_diag: Optional[SacrificeDiagnosis] = None,
    ) -> ClassifiedMove:
        return ClassifiedMove(
            ply_index=ply_index,
            move_number=move_number,
            mover=mover,
            san=san,
            uci=uci,
            label=label,
            tg_symbol=_TG_SYMBOLS[label],
            pgn_nag=_PGN_NAGS.get(label),
            ep_before=round(ep_before, 4),
            ep_after=round(ep_after, 4),
            best_ep=round(best_ep, 4),
            ep_loss=ep_loss,
            cp_loss=cp_loss,
            best_move_san=best_move_san,
            best_line_san=best_line_san,
            is_forced=is_forced,
            is_critical=is_critical,
            phase=phase,
            reason=reason,
            sacrifice_info=sac_diag,
        )

    if is_forced:
        return _build("Forced", False, "Only legal move in the position.")

    if ep_loss >= config.mistake_ep_max:
        return _build(
            "Blunder",
            True,
            f"Expected points fell by {ep_loss:.2f} (best: {best_move_san or 'N/A'}).",
        )

    if _is_missed_win_or_opportunity(
        prev_move, before_eval, after_eval, played_move_eval, mover, ep_loss, config
    ):
        return _build(
            "Miss",
            True,
            f"Missed strong advantage (EP loss {ep_loss:.2f}, best: {best_move_san or 'N/A'}).",
        )

    if ep_loss >= config.inaccuracy_ep_max:
        return _build(
            "Mistake",
            True,
            f"Expected points fell by {ep_loss:.2f} (best: {best_move_san or 'N/A'}).",
        )

    if ep_loss >= config.good_ep_max:
        return _build(
            "Inaccuracy",
            False,
            f"Expected points dipped by {ep_loss:.2f} (best: {best_move_san or 'N/A'}).",
        )

    is_great, great_reason = _evaluate_great_move(
        board_before, move, before_eval, after_eval, played_move_eval, mover, ep_loss, config
    )
    if is_great and great_reason:
        return _build("Great", True, great_reason)

    if _is_opening_book_move(board_before, move, book_reader):
        return _build("Book", False, "Verified in configured opening book.")

    is_exact_top = before_eval.best_move == move
    is_near_best = (
        not is_exact_top
        and ep_loss <= config.best_ep_tolerance
        and (cp_loss is None or cp_loss <= config.best_cp_tolerance)
    )
    if is_exact_top:
        return _build("Best", False, "Top engine choice.")
    if is_near_best or ep_loss <= config.excellent_ep_max:
        return _build("Excellent", False, f"Near-best move (EP loss {ep_loss:.2f}).")

    return _build("Good", False, f"Playable move (EP loss {ep_loss:.2f}).")


# ---------------------------------------------------------------------------
# Accuracy calculation
# ---------------------------------------------------------------------------

def _win_percent_from_ep(ep: float) -> float:
    return max(0.0, min(1.0, ep)) * 100.0


def _move_accuracy_percent(win_before_pct: float, win_after_pct: float) -> float:
    loss = max(0.0, win_before_pct - win_after_pct)
    scale = 0.04354 * (CCW_ACCURACY_SENSITIVITY / 2.6)
    raw = 103.1668 * math.exp(-scale * loss) - 3.1669
    return max(0.0, min(100.0, raw))


def compute_accuracy(moves: list[ClassifiedMove]) -> Optional[float]:
    if len(moves) < CCW_MIN_MOVES_FOR_ACCURACY:
        return None
    win_series: list[float] = []
    move_accs: list[float] = []
    for m in moves:
        w_before = _win_percent_from_ep(m.best_ep)
        w_after = _win_percent_from_ep(m.ep_after)
        win_series.append(w_before)
        move_accs.append(_move_accuracy_percent(w_before, w_after))

    n = len(move_accs)
    win_size = max(2, min(8, n // 10 if n >= 20 else 2))
    weights: list[float] = []
    for i in range(n):
        start = max(0, i - win_size // 2)
        end = min(n, start + win_size)
        window = win_series[start:end]
        sd = statistics.pstdev(window) if len(window) >= 2 else 0.5
        weights.append(max(0.5, min(12.0, sd)))

    total_w = sum(weights)
    if total_w <= 0:
        return None
    weighted_mean = sum(a * w for a, w in zip(move_accs, weights)) / total_w
    clamped = [max(1.0, a) for a in move_accs]
    harmonic_mean = n / sum(1.0 / a for a in clamped)
    return round(max(0.0, min(100.0, 0.5 * weighted_mean + 0.5 * harmonic_mean)), 1)


def compute_ccw_accuracy(moves: list[ClassifiedMove]) -> Optional[float]:
    return compute_accuracy(moves)


# ---------------------------------------------------------------------------
# Chat summary and detailed file report builder
# ---------------------------------------------------------------------------

def _count_label(moves: list[ClassifiedMove], label: str) -> int:
    return sum(1 for m in moves if m.label == label)


def _format_acc(acc: Optional[float]) -> str:
    return f"{acc}" if acc is not None else "N/A"


def _phase_summary_line(phase_name: str, moves: list[ClassifiedMove]) -> str:
    if not moves:
        return f"- {phase_name}: No moves recorded in this phase."
    acc = compute_accuracy(moves)
    mistakes_blunders = sum(1 for m in moves if m.label in ("Mistake", "Blunder", "Miss"))
    acc_txt = f"{acc}%" if acc is not None else "N/A"
    return (
        f"- {phase_name} ({len(moves)} plies, Acc: {acc_txt}): "
        f"{mistakes_blunders} critical error(s)/miss(es)."
    )


def _strongest_move_line(side_label: str, moves: list[ClassifiedMove]) -> str:
    if not moves:
        return f"- Strongest move by {side_label}: N/A"
    ranked = sorted(
        moves,
        key=lambda m: (
            2 if m.label == "Brilliant" else (1 if m.label == "Great" else (1 if m.label == "Best" else 0)),
            -m.ep_loss,
            m.ep_after,
        ),
        reverse=True,
    )
    top = ranked[0]
    prefix = f"{top.move_number}." if top.mover == chess.WHITE else f"{top.move_number}..."
    return f"- Strongest move by {side_label}: {prefix} {top.san} {top.tg_symbol} {top.label}"


def _format_full_move_by_move_list(classified_moves: list[ClassifiedMove]) -> str:
    by_num: dict[int, dict[str, ClassifiedMove]] = {}
    for cm in classified_moves:
        by_num.setdefault(cm.move_number, {})
        if cm.mover == chess.WHITE:
            by_num[cm.move_number]["w"] = cm
        else:
            by_num[cm.move_number]["b"] = cm

    lines: list[str] = []
    for move_num in sorted(by_num.keys()):
        pair = by_num[move_num]
        parts = [f"{move_num}."]
        if "w" in pair:
            w = pair["w"]
            parts.append(f"{w.san} {w.tg_symbol} {w.label}")
        if "b" in pair:
            b = pair["b"]
            parts.append(f"{b.san} {b.tg_symbol} {b.label}")
        lines.append(" ".join(parts))

    return "\n".join(lines) if lines else "No moves."


def build_ccw_report(
    parsed_game: ParsedGame,
    classified_moves: list[ClassifiedMove],
    book_enabled: bool = False,
) -> tuple[str, str]:
    white_moves = [m for m in classified_moves if m.mover == chess.WHITE]
    black_moves = [m for m in classified_moves if m.mover == chess.BLACK]

    white_acc = compute_accuracy(white_moves)
    black_acc = compute_accuracy(black_moves)

    white_name = parsed_game.headers["White"]
    black_name = parsed_game.headers["Black"]

    chat_lines = [
        f"Players    {white_name}    {black_name}",
        f"Accuracy   {_format_acc(white_acc)}    {_format_acc(black_acc)}",
        f"Brilliant  {_count_label(white_moves, 'Brilliant')}    !!    {_count_label(black_moves, 'Brilliant')}",
        f"Great      {_count_label(white_moves, 'Great')}    !     {_count_label(black_moves, 'Great')}",
        f"Book       {_count_label(white_moves, 'Book')}    📖    {_count_label(black_moves, 'Book')}",
        f"Best       {_count_label(white_moves, 'Best')}    ⭐    {_count_label(black_moves, 'Best')}",
        f"Excellent  {_count_label(white_moves, 'Excellent')}    👍    {_count_label(black_moves, 'Excellent')}",
        f"Good       {_count_label(white_moves, 'Good')}    ✓     {_count_label(black_moves, 'Good')}",
        f"Inaccuracy {_count_label(white_moves, 'Inaccuracy')}    ?!    {_count_label(black_moves, 'Inaccuracy')}",
        f"Mistake    {_count_label(white_moves, 'Mistake')}    ?     {_count_label(black_moves, 'Mistake')}",
        f"Miss       {_count_label(white_moves, 'Miss')}    ❌    {_count_label(black_moves, 'Miss')}",
        f"Blunder    {_count_label(white_moves, 'Blunder')}    ??    {_count_label(black_moves, 'Blunder')}",
    ]
    chat_summary_text = "\n".join(chat_lines)

    file_header_lines = [
        "♟ CCW CHESS REVIEW",
        f"White: {white_name} ({parsed_game.headers['WhiteElo']})",
        f"Black: {black_name} ({parsed_game.headers['BlackElo']})",
        f"Result: {parsed_game.result}",
        "",
        chat_summary_text,
    ]

    critical_moves = sorted(
        [m for m in classified_moves if m.is_critical],
        key=lambda m: (m.ep_loss, 1 if m.label in ("Blunder", "Miss", "Brilliant") else 0),
        reverse=True,
    )[:5]

    critical_lines: list[str] = []
    for cm in critical_moves:
        prefix = f"{cm.move_number}." if cm.mover == chess.WHITE else f"{cm.move_number}..."
        cp_part = f" (-{cm.cp_loss} cp)" if cm.cp_loss is not None else ""
        critical_lines.extend([
            f"{prefix} {cm.san} {cm.tg_symbol} {cm.label}",
            f"Expected Points lost: {cm.ep_loss:.2f}{cp_part}",
            f"Best move: {cm.best_move_san or 'N/A'} | Line: {cm.best_line_san}",
        ])

    best_highlights = [m for m in classified_moves if m.label in ("Brilliant", "Great")]
    if best_highlights:
        best_highlights.sort(
            key=lambda m: (1 if m.label == "Brilliant" else 0, -m.ep_loss),
            reverse=True,
        )
        bm = best_highlights[0]
        side_str = "White" if bm.mover == chess.WHITE else "Black"
        prefix = f"{bm.move_number}." if bm.mover == chess.WHITE else f"{bm.move_number}..."
        best_moment_line = f"{side_str} found {prefix} {bm.san} {bm.tg_symbol} {bm.label}."
    else:
        best_moves = [m for m in classified_moves if m.label == "Best"]
        if best_moves:
            bm = best_moves[0]
            side_str = "White" if bm.mover == chess.WHITE else "Black"
            prefix = f"{bm.move_number}." if bm.mover == chess.WHITE else f"{bm.move_number}..."
            best_moment_line = f"Top accuracy move: {side_str} played {prefix} {bm.san} {bm.tg_symbol} {bm.label}."
        else:
            best_moment_line = "No standout Brilliant or Great move verified."

    biggest_swing = max(classified_moves, key=lambda m: m.ep_loss, default=None)
    if biggest_swing and biggest_swing.ep_loss > 0:
        prefix = f"{biggest_swing.move_number}." if biggest_swing.mover == chess.WHITE else f"{biggest_swing.move_number}..."
        turning_line = (
            f"- Biggest turning point: {prefix} {biggest_swing.san} {biggest_swing.tg_symbol} "
            f"{biggest_swing.label} (EP lost: {biggest_swing.ep_loss:.2f})."
        )
    else:
        turning_line = "- Biggest turning point: Evenly contested throughout."

    misses = [m for m in classified_moves if m.label == "Miss"]
    if misses:
        top_miss = max(misses, key=lambda m: m.ep_loss)
        prefix = f"{top_miss.move_number}." if top_miss.mover == chess.WHITE else f"{top_miss.move_number}..."
        miss_line = (
            f"- Most important missed opportunity: {prefix} {top_miss.san} ❌ Miss "
            f"(best: {top_miss.best_move_san or 'N/A'})."
        )
    else:
        miss_line = "- Most important missed opportunity: None detected."

    opening_moves = [m for m in classified_moves if m.phase == "Opening"]
    middlegame_moves = [m for m in classified_moves if m.phase == "Middlegame"]
    endgame_moves = [m for m in classified_moves if m.phase == "Endgame"]
    book_note = "" if book_enabled else " (Book moves: 0 — no opening book configured)"

    annotated_game = chess.pgn.Game()
    for k, v in parsed_game.headers.items():
        annotated_game.headers[k] = v
    annotated_game.headers["Annotator"] = "CCW Chess Review"
    annotated_game.headers["Date"] = datetime.now(timezone.utc).strftime("%Y.%m.%d")

    node = annotated_game
    for cm in classified_moves:
        move_obj = chess.Move.from_uci(cm.uci)
        node = node.add_variation(move_obj)
        if cm.pgn_nag is not None:
            node.nags.add(cm.pgn_nag)
        cp_txt = f", cp_loss={cm.cp_loss}" if cm.cp_loss is not None else ""
        best_txt = f", best={cm.best_move_san}" if cm.best_move_san else ""
        line_txt = f", pv={cm.best_line_san}" if cm.best_line_san and cm.best_line_san != "-" else ""
        node.comment = (
            f"[{cm.label}, phase={cm.phase}, ep_loss={cm.ep_loss:.2f}{cp_txt}{best_txt}{line_txt}] "
            f"{cm.reason}"
        )

    exporter = chess.pgn.StringExporter(headers=True, variations=False, comments=True)
    annotated_pgn = annotated_game.accept(exporter)

    file_sections = [
        *file_header_lines,
        "",
        "CRITICAL MOMENTS",
        *(critical_lines or ["No critical moments detected."]),
        "",
        "BEST MOMENT",
        best_moment_line,
        "",
        "GAME SUMMARY",
        _phase_summary_line("Opening", opening_moves),
        _phase_summary_line("Middlegame", middlegame_moves),
        _phase_summary_line("Endgame", endgame_moves),
        turning_line,
        miss_line,
        _strongest_move_line("White", white_moves),
        _strongest_move_line("Black", black_moves),
        "",
        "MOVE-BY-MOVE REVIEW",
        _format_full_move_by_move_list(classified_moves),
        "",
        f"Note: Move classifications use CCW's Expected Points approximation (sensitivity={CCW_ACCURACY_SENSITIVITY}).{book_note}",
        "",
        "ANNOTATED PGN",
        annotated_pgn,
    ]
    full_file_content = "\n".join(file_sections)
    return chat_summary_text, full_file_content


# ---------------------------------------------------------------------------
# Local engine persistent session
# ---------------------------------------------------------------------------

class EngineReviewSession:
    def __init__(
        self,
        binary_path: str,
        depth: int,
        move_time_sec: float,
        multipv: int,
        threads: int,
        hash_mb: int,
        deep_depth: int,
        deep_time_sec: float,
        white_elo: Optional[int] = None,
        black_elo: Optional[int] = None,
    ) -> None:
        self.binary_path = binary_path
        self.depth = depth
        self.move_time_sec = move_time_sec
        self.multipv = multipv
        self.threads = threads
        self.hash_mb = hash_mb
        self.deep_depth = deep_depth
        self.deep_time_sec = deep_time_sec
        self.white_elo = white_elo
        self.black_elo = black_elo
        self._engine: Optional[chess.engine.SimpleEngine] = None
        self._io_lock = asyncio.Lock()

    def _elo_for_board(self, board: chess.Board) -> Optional[int]:
        return self.white_elo if board.turn == chess.WHITE else self.black_elo

    def _start_sync(self) -> None:
        path_obj = Path(self.binary_path)
        if not path_obj.exists() or not path_obj.is_file():
            raise FileNotFoundError(f"Engine binary not found at: {self.binary_path}")
        eng = chess.engine.SimpleEngine.popen_uci(str(path_obj))
        try:
            eng.configure({
                "Threads": self.threads,
                "Hash": self.hash_mb,
            })
        except Exception as exc:
            logger.debug("Engine configure warning: %s", exc)
        self._engine = eng

    def _analyse_fen_sync(
        self,
        fen: str,
        *,
        multipv: Optional[int] = None,
        depth_override: Optional[int] = None,
        time_override: Optional[float] = None,
        root_moves: Optional[list[chess.Move]] = None,
    ) -> PositionEval:
        if self._engine is None:
            raise RuntimeError("Engine is not running.")

        board = chess.Board(fen)
        ply = board.ply()
        elo = self._elo_for_board(board)

        if board.is_game_over():
            if board.is_checkmate():
                mate_val = -1 if board.turn == chess.WHITE else 1
                score_cp = 100000 if mate_val > 0 else -100000
                ep_w = 1.0 if mate_val > 0 else 0.0
                return PositionEval(
                    score_cp=score_cp,
                    mate_in=mate_val,
                    white_win_prob=ep_w,
                    white_draw_prob=0.0,
                    white_expected_points=ep_w,
                    best_move=None,
                    pv_san=[],
                    depth=self.depth,
                    source="terminal-checkmate",
                )
            return PositionEval(
                score_cp=0,
                mate_in=None,
                white_win_prob=0.0,
                white_draw_prob=1.0,
                white_expected_points=0.5,
                best_move=None,
                pv_san=[],
                depth=self.depth,
                source="terminal-draw",
            )

        use_depth = depth_override if depth_override is not None else self.depth
        use_time = time_override if time_override is not None else self.move_time_sec
        use_multipv = multipv if multipv is not None else self.multipv

        limit = chess.engine.Limit(depth=use_depth, time=use_time)
        info = self._engine.analyse(board, limit, multipv=use_multipv, root_moves=root_moves)
        entries = info if isinstance(info, list) else [info]
        top_entry = entries[0]

        pov = top_entry.get("score")
        if pov is not None:
            score_cp, mate_in, win_w, draw_w, ep_w = _pov_to_white_eval(pov, ply=ply, elo=elo)
        else:
            score_cp, mate_in = None, None
            win_w, draw_w, ep_w = _fallback_wdl_from_white_eval(None, None, elo=elo)

        pv_moves = top_entry.get("pv") or []
        best_move = pv_moves[0] if pv_moves else None
        pv_san: list[str] = []
        pv_board = board.copy()
        for mv in pv_moves[:6]:
            if mv in pv_board.legal_moves:
                pv_san.append(pv_board.san(mv))
                pv_board.push(mv)

        alt_moves_ep: dict[str, float] = {}
        mover = board.turn
        for item in entries:
            item_pv = item.get("pv") or []
            if not item_pv:
                continue
            cand_move = item_pv[0]
            item_pov = item.get("score")
            if item_pov is not None:
                _, _, _, _, item_ep_w = _pov_to_white_eval(item_pov, ply=ply, elo=elo)
                mover_ep = item_ep_w if mover == chess.WHITE else (1.0 - item_ep_w)
                alt_moves_ep[cand_move.uci()] = round(mover_ep, 4)

        reached_depth = int(top_entry.get("depth") or use_depth)
        return PositionEval(
            score_cp=score_cp,
            mate_in=mate_in,
            white_win_prob=win_w,
            white_draw_prob=draw_w,
            white_expected_points=ep_w,
            best_move=best_move,
            pv_san=pv_san,
            alt_moves_ep=alt_moves_ep,
            depth=reached_depth,
            source="local-engine",
        )

    def _close_sync(self) -> None:
        eng = self._engine
        self._engine = None
        if eng is None:
            return
        try:
            eng.quit()
        except Exception:
            proc = getattr(eng, "protocol", None)
            transport = getattr(proc, "transport", None) if proc else None
            if transport is not None:
                try:
                    transport.kill()
                except Exception:
                    pass

    async def start(self, loop: asyncio.AbstractEventLoop) -> None:
        async with self._io_lock:
            await loop.run_in_executor(_ENGINE_EXECUTOR, self._start_sync)

    async def analyse_fen(
        self,
        loop: asyncio.AbstractEventLoop,
        fen: str,
        *,
        label: str = "",
        multipv: Optional[int] = None,
        depth_override: Optional[int] = None,
        time_override: Optional[float] = None,
        root_moves: Optional[list[chess.Move]] = None,
    ) -> PositionEval:
        async with self._io_lock:
            return await loop.run_in_executor(
                _ENGINE_EXECUTOR,
                lambda: self._analyse_fen_sync(
                    fen,
                    multipv=multipv,
                    depth_override=depth_override,
                    time_override=time_override,
                    root_moves=root_moves,
                ),
            )

    async def close(self, loop: asyncio.AbstractEventLoop) -> None:
        async with self._io_lock:
            await loop.run_in_executor(_ENGINE_EXECUTOR, self._close_sync)


async def run_full_analysis_pipeline(event, status_msg=None) -> tuple[str, str]:
    await safe_edit_message(status_msg, "Bot analysing game...")
    pgn_text, _ = await get_pgn_for_analysis(event)
    parsed = parse_and_validate_pgn(pgn_text)

    if parsed.result == "*":
        raise ValueError(
            "This game does not have a completed result yet (*). "
            "Please run /analyze once the game finishes."
        )

    book_reader: Optional[chess.polyglot.MemoryMappedReader] = None
    book_enabled = False
    if OPENING_BOOK_PATH and Path(OPENING_BOOK_PATH).is_file():
        try:
            book_reader = chess.polyglot.open_reader(OPENING_BOOK_PATH)
            book_enabled = True
        except Exception as exc:
            logger.warning("Failed opening book at %s: %s", OPENING_BOOK_PATH, exc)

    eval_cache: dict[tuple[str, int], PositionEval] = {}
    loop = asyncio.get_running_loop()
    engine_session = EngineReviewSession(
        binary_path=STOCKFISH_PATH,
        depth=STOCKFISH_DEPTH,
        move_time_sec=STOCKFISH_MOVE_TIME_SEC,
        multipv=STOCKFISH_MULTIPV,
        threads=STOCKFISH_THREADS,
        hash_mb=STOCKFISH_HASH_MB,
        deep_depth=STOCKFISH_DEEP_DEPTH,
        deep_time_sec=STOCKFISH_DEEP_TIME_SEC,
        white_elo=_parse_elo(parsed.headers.get("WhiteElo")),
        black_elo=_parse_elo(parsed.headers.get("BlackElo")),
    )

    engine_started = False
    try:
        async def ensure_engine() -> None:
            nonlocal engine_started
            if not engine_started:
                await engine_session.start(loop)
                engine_started = True

        async def get_eval_cached(
            board_state: chess.Board,
            pos_tag: str,
            *,
            multipv: Optional[int] = None,
        ) -> PositionEval:
            eff_mpv = multipv if multipv is not None else STOCKFISH_MULTIPV
            fen = board_state.fen()
            key = (fen, eff_mpv)
            if key in eval_cache:
                return eval_cache[key]

            await ensure_engine()
            pos_eval = await engine_session.analyse_fen(
                loop, fen, label=pos_tag, multipv=eff_mpv
            )
            eval_cache[key] = pos_eval
            return pos_eval

        classified: list[ClassifiedMove] = []
        prev_after_eval: Optional[PositionEval] = None
        prev_classified: Optional[ClassifiedMove] = None
        total_plies = len(parsed.moves)
        last_reported_bucket = 0
        cfg = ClassificationConfig()

        for ply_idx, (board_before, move) in enumerate(parsed.moves):
            current_ply = ply_idx + 1
            bucket = current_ply // PROGRESS_INTERVAL_PLIES
            if bucket > last_reported_bucket and current_ply < total_plies:
                last_reported_bucket = bucket
                await safe_edit_message(status_msg, "Bot analysing game...")

            before_eval = (
                prev_after_eval
                if (
                    prev_after_eval is not None
                    and len(prev_after_eval.alt_moves_ep) >= min(STOCKFISH_MULTIPV, len(list(board_before.legal_moves)))
                )
                else await get_eval_cached(
                    board_before, f"ply {current_ply} before", multipv=STOCKFISH_MULTIPV
                )
            )

            board_after = board_before.copy()
            board_after.push(move)
            after_eval = await get_eval_cached(
                board_after, f"ply {current_ply} after", multipv=1
            )
            prev_after_eval = after_eval

            played_root_eval: Optional[PositionEval] = None
            mover = board_before.turn
            ep_before_m = before_eval.expected_points_for(mover)
            ep_after_m = after_eval.expected_points_for(mover)
            if (
                before_eval.best_move != move
                and move.uci() not in before_eval.alt_moves_ep
                and len(list(board_before.legal_moves)) > 1
                and abs(ep_before_m - ep_after_m) >= 0.03
            ):
                await ensure_engine()
                played_root_eval = await engine_session.analyse_fen(
                    loop,
                    board_before.fen(),
                    label=f"ply {current_ply} restricted {move.uci()}",
                    multipv=1,
                    root_moves=[move],
                )

            cm = classify_move(
                ply_index=ply_idx,
                total_plies=total_plies,
                board_before=board_before,
                move=move,
                before_eval=before_eval,
                after_eval=after_eval,
                played_move_eval=played_root_eval,
                prev_move=prev_classified,
                book_reader=book_reader,
                cfg=cfg,
            )

            if cm.label in ("Great", "Miss"):
                await ensure_engine()
                deep_after = await engine_session.analyse_fen(
                    loop,
                    board_after.fen(),
                    label=f"ply {current_ply} deep verify",
                    multipv=1,
                    depth_override=STOCKFISH_DEEP_DEPTH,
                    time_override=STOCKFISH_DEEP_TIME_SEC,
                )
                cm = classify_move(
                    ply_index=ply_idx,
                    total_plies=total_plies,
                    board_before=board_before,
                    move=move,
                    before_eval=before_eval,
                    after_eval=deep_after,
                    played_move_eval=deep_after,
                    prev_move=prev_classified,
                    book_reader=book_reader,
                    cfg=cfg,
                )

            if cm.label not in ("Forced", "Blunder", "Mistake", "Miss", "Inaccuracy"):
                if _sacrifice_offers(board_before, move, mover):
                    await ensure_engine()
                    mover_elo = (
                        engine_session.white_elo
                        if mover == chess.WHITE
                        else engine_session.black_elo
                    )
                    is_brill, sac_diag, brill_reason = await verify_brilliant(
                        board_before=board_before,
                        move=move,
                        before_eval=before_eval,
                        after_eval=after_eval,
                        played_move_eval=played_root_eval,
                        mover=mover,
                        mover_elo=mover_elo,
                        cfg=cfg,
                        engine_session=engine_session,
                        loop=loop,
                    )
                    cm.sacrifice_info = sac_diag
                    if is_brill:
                        cm.label = "Brilliant"
                        cm.tg_symbol = _TG_SYMBOLS["Brilliant"]
                        cm.pgn_nag = _PGN_NAGS["Brilliant"]
                        cm.is_critical = True
                        cm.reason = brill_reason

            classified.append(cm)
            prev_classified = cm

        await safe_edit_message(status_msg, "Bot analysing game...")
        return build_ccw_report(parsed, classified, book_enabled=book_enabled)

    except asyncio.CancelledError:
        logger.warning("CCW game review task cancelled.")
        raise
    finally:
        if engine_started:
            await engine_session.close(loop)
        if book_reader is not None:
            try:
                book_reader.close()
            except Exception:
                pass


ANALYSIS_HELP_TEXT = (
    "CCW Chess Review Commands:\n"
    "- /analyze : Run analysis and send summary + details file.\n"
    "- .pgna : Reply to a game message to extract and analyze.\n"
    "- /analysis help : Show this help."
)


async def _execute_analysis_command(event, initial_text: str) -> None:
    chat_id = event.chat_id
    lock = get_chat_lock(chat_id)

    if chat_id in _ACTIVE_CHAT_ANALYSES or lock.locked():
        await event.reply("Bot analysing game...")
        return

    _ACTIVE_CHAT_ANALYSES.add(chat_id)
    status_msg = await event.reply(initial_text)
    temp_report_path: Optional[Path] = None

    async with lock:
        try:
            task = asyncio.create_task(run_full_analysis_pipeline(event, status_msg))
            try:
                chat_summary_text, full_file_content = await asyncio.wait_for(
                    task,
                    timeout=ANALYSIS_TIMEOUT_SEC,
                )
            except asyncio.TimeoutError:
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
                await safe_edit_message(status_msg, "Analysis timed out.")
                return
            except asyncio.CancelledError:
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
                raise

            temp_report_path = Path(f"ccw_analysis_{event.id}_{chat_id}.txt")
            temp_report_path.write_text(full_file_content, encoding="utf-8")

            await safe_delete_message(status_msg)
            await event.reply(chat_summary_text)
            await event.reply(file=str(temp_report_path))

        except Exception as exc:
            logger.exception("Analysis failed in chat %s", chat_id)
            await safe_edit_message(status_msg, f"Error:\n{str(exc)}")
        finally:
            await cleanup_temp_file(temp_report_path)
            _ACTIVE_CHAT_ANALYSES.discard(chat_id)


@client.on(
    events.NewMessage(
        pattern=r"^/analysis(?:\s+help)?(?:\s+.*)?$",
        func=lambda e: is_command_allowed(e),
    )
)
async def analysis_help_handler(event):
    raw = (event.raw_text or "").strip().lower()
    if raw == "/analysis" or raw.startswith("/analysis help"):
        await event.reply(ANALYSIS_HELP_TEXT)
        raise events.StopPropagation


@client.on(
    events.NewMessage(
        pattern=r"^/analyze(?:\s+(.*))?$",
        func=lambda e: is_command_allowed(e),
    )
)
async def analyze_command_handler(event):
    subarg = (event.pattern_match.group(1) or "").strip().lower()
    if subarg:
        await event.reply("Unsupported filter.")
        return

    await _execute_analysis_command(event, "Bot analysing game...")


# ---------------------------------------------------------------------------
# PGN and admin handlers
# ---------------------------------------------------------------------------

@client.on(events.NewMessage(pattern=r"\.pgn$"))
async def pgn_handler(event):
    if not is_command_allowed(event):
        return

    if not event.is_reply:
        return await event.reply("Reply to a GameFactory game.")

    reply = await event.get_reply_message()
    if reply is None:
        return await event.reply("Replied message could not be found.")

    url = await resolve_game_url_from_message(event.chat_id, reply)
    if not url:
        return await event.reply("Not a valid GameFactory game message.")

    status = await event.reply("Bot analysing game...")
    temp_file: Optional[Path] = None

    try:
        pgn = await scrape_pgn_from_url(url)
        clean_pgn = pgn.strip()

        if len(clean_pgn) > 3500:
            temp_file = Path(f"game_{reply.id}_{event.chat_id}.pgn")
            temp_file.write_text(clean_pgn, encoding="utf-8")

            await safe_delete_message(status)
            await event.reply(file=str(temp_file))
        else:
            await safe_edit_message(status, clean_pgn)

    except Exception as exc:
        logger.warning("PGN extraction error on message %s: %s", reply.id, exc)
        await safe_edit_message(status, f"Error:\n{str(exc)}")
    finally:
        await cleanup_temp_file(temp_file)


@client.on(events.NewMessage(pattern=r"\.pgna$"))
async def pgn_and_analyze_handler(event):
    if not is_command_allowed(event):
        return

    if not event.is_reply:
        return await event.reply("Reply to a GameFactory game.")

    reply = await event.get_reply_message()
    if reply is None:
        return await event.reply("Replied message could not be found.")

    await _execute_analysis_command(event, "Bot analysing game...")


@client.on(events.NewMessage(pattern=r"\.sudo(?:\s+(\d+))?$"))
async def sudo_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    user_id = None
    if event.pattern_match.group(1):
        user_id = int(event.pattern_match.group(1))
    elif event.is_reply:
        reply = await event.get_reply_message()
        if reply is not None:
            user_id = reply.sender_id

    if not user_id:
        return await event.reply(
            "Usage:\n"
            ".sudo <user_id>\n"
            "or reply to a user's message with .sudo"
        )

    permissions["sudo_users"][str(user_id)] = True
    save_permissions(permissions)
    await event.reply(f"User {user_id} allowed.")


@client.on(events.NewMessage(pattern=r"\.unsudo(?:\s+(\d+))?$"))
async def unsudo_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    user_id = None
    if event.pattern_match.group(1):
        user_id = int(event.pattern_match.group(1))
    elif event.is_reply:
        reply = await event.get_reply_message()
        if reply is not None:
            user_id = reply.sender_id

    if not user_id:
        return await event.reply(
            "Usage:\n"
            ".unsudo <user_id>\n"
            "or reply to a user's message with .unsudo"
        )

    permissions["sudo_users"][str(user_id)] = False
    save_permissions(permissions)
    await event.reply(f"User {user_id} disabled.")


@client.on(events.NewMessage(pattern=r"\.sudolist$"))
async def sudo_list_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    users = permissions["sudo_users"]
    if not users:
        return await event.reply("No sudo users configured.")

    lines = ["Sudo Users", ""]
    for user_id, enabled in users.items():
        status = "Enabled" if enabled else "Disabled"
        lines.append(f"{user_id} - {status}")

    await event.reply("\n".join(lines))


@client.on(events.NewMessage(pattern=r"\.allowgroup$"))
async def allow_group_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    if not event.is_group:
        return await event.reply("Group only.")

    chat_id = event.chat_id
    permissions["allowed_groups"][str(chat_id)] = True
    save_permissions(permissions)
    await event.reply(f"Group {chat_id} allowed.")


@client.on(events.NewMessage(pattern=r"\.denygroup$"))
async def deny_group_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    if not event.is_group:
        return await event.reply("Group only.")

    chat_id = event.chat_id
    permissions["allowed_groups"][str(chat_id)] = False
    save_permissions(permissions)
    await event.reply(f"Group {chat_id} disabled.")


@client.on(events.NewMessage(pattern=r"\.enable$"))
async def enable_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    permissions["enabled"] = True
    save_permissions(permissions)
    await event.reply("Enabled.")


@client.on(events.NewMessage(pattern=r"\.disable$"))
async def disable_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    permissions["enabled"] = False
    save_permissions(permissions)
    await event.reply("Disabled.")


@client.on(events.NewMessage(pattern=r"\.grouplist$"))
async def group_list_handler(event):
    if event.sender_id not in OWNER_IDS:
        return

    groups = permissions["allowed_groups"]
    if not groups:
        return await event.reply("No groups configured.")

    lines = ["Allowed Groups", ""]
    for chat_id, enabled in groups.items():
        status = "Enabled" if enabled else "Disabled"
        lines.append(f"{chat_id} - {status}")

    await event.reply("\n".join(lines))


def main() -> None:
    logger.info("Bot analysing game...")
    client.start()
    saved_session = client.session.save()
    save_session_string(saved_session)
    try:
        client.run_until_disconnected()
    finally:
        _ENGINE_EXECUTOR.shutdown(wait=False, cancel_futures=True)


if __name__ == "__main__":
    main()