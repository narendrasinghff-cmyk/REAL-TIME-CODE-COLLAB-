"""Flask and Socket.IO application entry point.

Run from the project directory with ``python main.py``. The server listens on
network interfaces for LAN collaboration; Flask's interactive debugger stays
disabled.
"""

from __future__ import annotations

import codecs
import logging
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Generator
from urllib.parse import urlsplit

from dotenv import load_dotenv
from flask import Flask, jsonify, redirect, render_template, request, session, url_for
from flask_socketio import SocketIO, emit, join_room, leave_room
from werkzeug.exceptions import HTTPException
from werkzeug.security import check_password_hash, generate_password_hash


BASE_DIR = Path(__file__).resolve().parent
DATABASE_PATH = BASE_DIR / "DataBase" / "collab.db"
SCHEMA_PATH = BASE_DIR / "DataBase" / "database.sql"
WORKSPACES_PATH = BASE_DIR / "project-workspaces"
SUPPORTED_EXTENSIONS = {
    ".c",
    ".cpp",
    ".css",
    ".go",
    ".html",
    ".java",
    ".js",
    ".php",
    ".py",
    ".rb",
}
MAX_FILE_SIZE = 1_000_000
MAX_TERMINAL_OUTPUT = 1_000_000
MAX_TERMINAL_INPUT = 10_000
MAX_RUN_SECONDS = 60
MAX_BUILD_SECONDS = 20
MAX_CONCURRENT_RUNS = 4
FILENAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._ -]{0,79}\Z")
USERNAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{2,29}\Z")
STARTER_CODE = 'print("Hello, CodeCollab!")\n'

load_dotenv(BASE_DIR / ".env")

app = Flask(
    __name__,
    template_folder=str(BASE_DIR / "templates"),
    static_folder=str(BASE_DIR / "static"),
)
app.config.update(
    SECRET_KEY=os.environ.get("FLASK_SECRET_KEY") or secrets.token_hex(32),
    MAX_CONTENT_LENGTH=2 * MAX_FILE_SIZE,
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
)
socketio = SocketIO(
    app,
    async_mode="threading",
    max_http_buffer_size=2 * MAX_FILE_SIZE,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

_state_lock = threading.RLock()
_socket_clients: dict[str, dict[str, Any]] = {}
_socket_users: dict[str, dict[str, Any]] = {}
_file_locks: dict[tuple[int, str], str] = {}
_terminal_runs: dict[str, dict[str, Any]] = {}
_runs_by_client: dict[str, str] = {}


@contextmanager
def database() -> Generator[sqlite3.Connection, None, None]:
    """Open a transaction with foreign-key checks enabled."""
    connection = sqlite3.connect(DATABASE_PATH, timeout=10)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def initialize_database() -> None:
    if not SCHEMA_PATH.is_file():
        raise FileNotFoundError(f"Database schema is missing: {SCHEMA_PATH}")
    DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    WORKSPACES_PATH.mkdir(parents=True, exist_ok=True)
    with database() as connection:
        connection.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))


def project_directory(project_id: int) -> Path:
    root = WORKSPACES_PATH.resolve()
    directory = WORKSPACES_PATH / str(project_id)
    if directory.is_symlink() or directory.resolve().parent != root:
        raise OSError("Project workspace path is not a safe directory.")
    return directory


def is_valid_filename(filename: Any) -> bool:
    if not isinstance(filename, str) or not FILENAME_PATTERN.fullmatch(filename):
        return False
    windows_stem = filename.split(".", 1)[0].upper()
    reserved_names = {"CON", "PRN", "AUX", "NUL"}
    reserved_names.update(f"COM{number}" for number in range(1, 10))
    reserved_names.update(f"LPT{number}" for number in range(1, 10))
    return (
        filename not in {".", ".."}
        and windows_stem not in reserved_names
        and Path(filename).suffix.lower() in SUPPORTED_EXTENSIONS
    )


def write_workspace_file(project_id: int, filename: str, code: str) -> None:
    if not is_valid_filename(filename):
        raise ValueError("Invalid project file name.")
    directory = project_directory(project_id)
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / filename
    if destination.is_symlink():
        raise OSError("Refusing to write through a symbolic link.")
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=directory,
            prefix=".collab-",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)
            temporary_file.write(code)
        temporary_path.replace(destination)
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def project_file_map(project_id: int) -> dict[str, str]:
    with database() as connection:
        rows = connection.execute(
            "SELECT filename, code FROM project_files "
            "WHERE project_id = ? ORDER BY filename",
            (project_id,),
        ).fetchall()
        if rows:
            files = {row["filename"]: row["code"] for row in rows}
        else:
            files = {}
            directory = project_directory(project_id)
            if directory.is_dir():
                for path in sorted(directory.iterdir()):
                    if (
                        path.is_file()
                        and not path.is_symlink()
                        and is_valid_filename(path.name)
                        and path.stat().st_size <= MAX_FILE_SIZE
                    ):
                        try:
                            files[path.name] = path.read_text(encoding="utf-8")
                        except UnicodeDecodeError:
                            logger.warning(
                                "Skipping non-UTF-8 project file %s",
                                path,
                            )

            if not files:
                files = {"project.py": STARTER_CODE}
            connection.executemany(
                "INSERT INTO project_files (project_id, filename, code) "
                "VALUES (?, ?, ?)",
                [
                    (project_id, filename, code)
                    for filename, code in files.items()
                ],
            )

    for filename, code in files.items():
        write_workspace_file(project_id, filename, code)
    return files


def get_project(project_id: int) -> dict[str, Any] | None:
    with database() as connection:
        row = connection.execute(
            "SELECT id, name, description, room_id, created_at "
            "FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
    return dict(row) if row else None


def get_project_by_room(room_id: Any) -> dict[str, Any] | None:
    if not isinstance(room_id, str) or not room_id:
        return None
    with database() as connection:
        row = connection.execute(
            "SELECT id, name, description, room_id, created_at "
            "FROM projects WHERE room_id = ?",
            (room_id,),
        ).fetchone()
    return dict(row) if row else None


def json_error(message: str, status: int):
    return jsonify(error=message), status


def request_data() -> dict[str, Any] | None:
    if not request.is_json:
        return None
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else None


def get_user_by_id(user_id: int) -> dict[str, Any] | None:
    with database() as connection:
        row = connection.execute(
            "SELECT id, username FROM users WHERE id = ?",
            (user_id,),
        ).fetchone()
    return dict(row) if row else None


def get_current_user() -> dict[str, Any] | None:
    user_id = session.get("user_id")
    if not isinstance(user_id, int) or isinstance(user_id, bool):
        return None
    return get_user_by_id(user_id)


def csrf_token() -> str:
    token = session.get("_csrf_token")
    if not isinstance(token, str):
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


def safe_next_url(target: Any) -> str:
    if (
        not isinstance(target, str)
        or not target.startswith("/")
        or target.startswith("//")
        or "\\" in target
        or any(ord(character) < 32 for character in target)
    ):
        return url_for("dashboard")
    parsed = urlsplit(target)
    if parsed.scheme or parsed.netloc:
        return url_for("dashboard")
    return target


@app.context_processor
def inject_auth_context() -> dict[str, Any]:
    return {
        "authenticated_user": get_current_user(),
        "csrf_token": csrf_token,
    }


@app.before_request
def require_authentication_and_csrf():
    public_endpoints = {"login", "signup", "static"}
    if request.endpoint not in public_endpoints and get_current_user() is None:
        if request.path.startswith("/api/"):
            return json_error("Sign in to continue.", 401)
        return redirect(
            url_for("login", next=request.full_path.rstrip("?"))
        )

    if request.method in {"POST", "PUT", "PATCH", "DELETE"}:
        expected = session.get("_csrf_token")
        provided = request.form.get("_csrf_token") or request.headers.get(
            "X-CSRF-Token"
        )
        if (
            not isinstance(expected, str)
            or not isinstance(provided, str)
            or not secrets.compare_digest(expected, provided)
        ):
            if request.path.startswith("/api/"):
                return json_error("The request token is invalid or expired.", 400)
            return "The request token is invalid or expired.", 400
    return None


def disconnect_user_sockets(user_id: int) -> None:
    with _state_lock:
        socket_ids = [
            sid
            for sid, user in _socket_users.items()
            if user["id"] == user_id
        ]
    for sid in socket_ids:
        socketio.server.disconnect(sid, namespace="/")


def clients_in_project(project_id: int) -> list[dict[str, Any]]:
    with _state_lock:
        return [
            dict(client)
            for client in _socket_clients.values()
            if client["project_id"] == project_id
        ]


@app.route("/login", methods=["GET", "POST"])
def login():
    if get_current_user() is not None:
        return redirect(url_for("dashboard"))

    next_url = safe_next_url(
        request.args.get("next") or request.form.get("next")
    )
    error = None
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "")
        user = None
        if USERNAME_PATTERN.fullmatch(username) and len(password) <= 128:
            with database() as connection:
                user = connection.execute(
                    "SELECT id, username, password_hash FROM users "
                    "WHERE username = ? COLLATE NOCASE",
                    (username,),
                ).fetchone()
        if user is None or not check_password_hash(
            user["password_hash"], password
        ):
            error = "Invalid username or password."
        else:
            session.clear()
            session["user_id"] = user["id"]
            return redirect(next_url)

    return render_template(
        "auth.html",
        mode="login",
        error=error,
        next_url=next_url,
    )


@app.route("/signup", methods=["GET", "POST"])
def signup():
    if get_current_user() is not None:
        return redirect(url_for("dashboard"))

    next_url = safe_next_url(
        request.args.get("next") or request.form.get("next")
    )
    error = None
    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")
        if not USERNAME_PATTERN.fullmatch(username):
            error = (
                "Use 3–30 letters, numbers, dots, underscores, or hyphens "
                "for your username."
            )
        elif len(password) < 8 or len(password) > 128:
            error = "Your password must be between 8 and 128 characters."
        elif password != confirm_password:
            error = "The passwords do not match."
        else:
            try:
                with database() as connection:
                    cursor = connection.execute(
                        "INSERT INTO users (username, password_hash) "
                        "VALUES (?, ?)",
                        (username, generate_password_hash(password)),
                    )
                    user_id = int(cursor.lastrowid)
            except sqlite3.IntegrityError:
                error = "That username is already in use."
            else:
                session.clear()
                session["user_id"] = user_id
                return redirect(next_url)

    return render_template(
        "auth.html",
        mode="signup",
        error=error,
        next_url=next_url,
    )


@app.post("/logout")
def logout():
    user = get_current_user()
    if user is not None:
        disconnect_user_sockets(user["id"])
    session.clear()
    return redirect(url_for("login"))


@app.get("/")
def dashboard():
    return render_template("dashboard.html", user=get_current_user())


@app.get("/editor/<int:project_id>")
def editor(project_id: int):
    project = get_project(project_id)
    if project is None:
        return render_template("dashboard.html", user=get_current_user()), 404
    return render_template(
        "editor.html",
        project=project,
        user=get_current_user(),
    )


@app.get("/api/projects")
def list_projects():
    with database() as connection:
        rows = connection.execute(
            "SELECT id, name, description, created_at "
            "FROM projects ORDER BY created_at DESC, id DESC"
        ).fetchall()
    return jsonify([dict(row) for row in rows])


@app.post("/api/projects")
def create_project():
    data = request_data()
    if data is None:
        return json_error("Send project details as JSON.", 400)
    name = data.get("name")
    description = data.get("description", "")
    if not isinstance(name, str) or not name.strip() or len(name.strip()) > 60:
        return json_error("Project name must contain 1 to 60 characters.", 400)
    if not isinstance(description, str) or len(description) > 250:
        return json_error("Project description must be 250 characters or fewer.", 400)

    name = name.strip()
    room_id = secrets.token_hex(16)
    with database() as connection:
        cursor = connection.execute(
            "INSERT INTO projects (name, description, room_id) VALUES (?, ?, ?)",
            (name, description.strip(), room_id),
        )
        project_id = int(cursor.lastrowid)
        connection.execute(
            "INSERT INTO project_files (project_id, filename, code) "
            "VALUES (?, ?, ?)",
            (project_id, "project.py", STARTER_CODE),
        )
        write_workspace_file(project_id, "project.py", STARTER_CODE)
        row = connection.execute(
            "SELECT id, name, description, created_at FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
    return jsonify(dict(row)), 201


@app.delete("/api/projects/<int:project_id>")
def delete_project(project_id: int):
    directory = project_directory(project_id)
    with database() as connection:
        project = connection.execute(
            "SELECT id FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        if project is None:
            return json_error("Project not found.", 404)
        connection.execute(
            "DELETE FROM project_files WHERE project_id = ?", (project_id,)
        )
        connection.execute("DELETE FROM projects WHERE id = ?", (project_id,))

    if directory.exists():
        try:
            shutil.rmtree(directory)
        except OSError:
            logger.exception("Could not remove deleted project workspace %s", directory)
            return json_error(
                "The project was deleted, but its workspace files could not be removed.",
                500,
            )
    return jsonify(ok=True)


@app.get("/api/projects/<int:project_id>/files")
def list_project_files(project_id: int):
    if get_project(project_id) is None:
        return json_error("Project not found.", 404)
    try:
        return jsonify(files=project_file_map(project_id))
    except (OSError, ValueError):
        logger.exception("Could not read project files for project %s", project_id)
        return json_error("The project files could not be read.", 500)


@app.post("/api/projects/<int:project_id>/files")
def create_project_file(project_id: int):
    if get_project(project_id) is None:
        return json_error("Project not found.", 404)
    data = request_data()
    if data is None or not is_valid_filename(data.get("filename")):
        return json_error("Choose a supported file name without folders or paths.", 400)
    filename = data["filename"]

    try:
        with database() as connection:
            exists = connection.execute(
                "SELECT 1 FROM project_files "
                "WHERE project_id = ? AND filename = ? COLLATE NOCASE",
                (project_id, filename),
            ).fetchone()
            if exists:
                return json_error("A file with that name already exists.", 409)
            connection.execute(
                "INSERT INTO project_files (project_id, filename, code) "
                "VALUES (?, ?, '')",
                (project_id, filename),
            )
            write_workspace_file(project_id, filename, "")
    except sqlite3.IntegrityError:
        return json_error("A file with that name already exists.", 409)
    except (OSError, ValueError):
        logger.exception("Could not create %s in project %s", filename, project_id)
        return json_error("The file could not be created.", 500)

    project = get_project(project_id)
    if project is not None:
        socketio.emit(
            "file_created",
            {"filename": filename},
            to=project["room_id"],
        )
    return jsonify(filename=filename, code=""), 201


def socket_project(payload: Any) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(payload, dict):
        return None, "Invalid workspace request."
    room_id = payload.get("room")
    project = get_project_by_room(room_id)
    with _state_lock:
        client = _socket_clients.get(request.sid)
        user = _socket_users.get(request.sid)
        if client is not None:
            client = dict(client)
        if user is not None:
            user = dict(user)
    if (
        project is None
        or client is None
        or user is None
        or client["user_id"] != user["id"]
        or client["room"] != room_id
        or client["project_id"] != project["id"]
    ):
        return None, "Join this workspace before editing."
    return project, None


def editors_for_project(project_id: int) -> dict[str, list[dict[str, str]]]:
    result: dict[str, list[dict[str, str]]] = {}
    with _state_lock:
        for (locked_project_id, filename), sid in _file_locks.items():
            if locked_project_id != project_id:
                continue
            client = _socket_clients.get(sid)
            if client:
                result.setdefault(filename, []).append(
                    {"username": client["username"]}
                )
    return result


def broadcast_editors(project: dict[str, Any]) -> None:
    socketio.emit(
        "file_editors",
        editors_for_project(project["id"]),
        to=project["room_id"],
    )


def release_client_file(sid: str) -> int | None:
    with _state_lock:
        client = _socket_clients.get(sid)
        if client is None:
            return None
        filename = client.get("active_file")
        if filename:
            key = (client["project_id"], filename)
            if _file_locks.get(key) == sid:
                del _file_locks[key]
            client["active_file"] = None
        return client["project_id"] if filename else None


@socketio.on("connect")
def socket_connect(_auth: Any = None):
    if _auth is not None and not isinstance(_auth, dict):
        return False
    user = get_current_user()
    if user is None:
        return False
    with _state_lock:
        _socket_users[request.sid] = user


@socketio.on("join_workspace")
def join_workspace(payload: Any):
    if not isinstance(payload, dict):
        return {"error": "Invalid workspace request."}
    sid = request.sid
    with _state_lock:
        user = _socket_users.get(sid)
        if user is not None:
            user = dict(user)
    if user is None:
        return {"error": "Sign in before joining a workspace."}
    project = get_project_by_room(payload.get("room"))
    if project is None:
        return {"error": "Project not found."}
    username = user["username"]

    old_project_id = release_client_file(sid)
    with _state_lock:
        previous = _socket_clients.pop(sid, None)
    if previous:
        leave_room(previous["room"], sid=sid)
        old_project = get_project(previous["project_id"])
        if old_project:
            broadcast_editors(old_project)
            socketio.emit(
                "user_list",
                [
                    client["username"]
                    for client in clients_in_project(old_project["id"])
                ],
                to=old_project["room_id"],
            )
    elif old_project_id is not None:
        old_project = get_project(old_project_id)
        if old_project:
            broadcast_editors(old_project)

    try:
        files = project_file_map(project["id"])
    except (OSError, ValueError):
        logger.exception("Could not load project %s files", project["id"])
        return {"error": "The project files could not be loaded."}

    with _state_lock:
        _socket_clients[sid] = {
            "project_id": project["id"],
            "room": project["room_id"],
            "username": username,
            "user_id": user["id"],
            "active_file": None,
        }
    join_room(project["room_id"], sid=sid)
    emit("initial_files", files, to=sid)
    socketio.emit(
        "user_list",
        [client["username"] for client in clients_in_project(project["id"])],
        to=project["room_id"],
    )
    return {"ok": True}


@socketio.on("file_focus")
def focus_file(payload: Any):
    project, error = socket_project(payload)
    if error:
        return {"error": error}
    assert project is not None
    filename = payload.get("filename")
    try:
        files = project_file_map(project["id"])
    except (OSError, ValueError):
        logger.exception("Could not load files for project %s", project["id"])
        return {"error": "Project files could not be loaded."}
    if not isinstance(filename, str) or filename not in files:
        return {"error": "That project file does not exist."}

    sid = request.sid
    old_project_id = release_client_file(sid)
    key = (project["id"], filename)
    with _state_lock:
        owner_sid = _file_locks.get(key)
        if owner_sid is None or owner_sid == sid:
            _file_locks[key] = sid
            _socket_clients[sid]["active_file"] = filename
            owner_name = None
            locked = True
        else:
            owner = _socket_clients.get(owner_sid)
            owner_name = owner["username"] if owner else "another collaborator"
            locked = False

    if old_project_id is not None:
        old_project = get_project(old_project_id)
        if old_project:
            broadcast_editors(old_project)
    broadcast_editors(project)
    emit(
        "file_lock_status",
        {"filename": filename, "locked": locked, "username": owner_name},
        to=sid,
    )
    if not locked:
        emit(
            "file_editor_conflict",
            {"filename": filename, "editors": [owner_name]},
            to=sid,
        )
    return {"ok": locked}


@socketio.on("file_delete")
def delete_project_file_event(payload: Any):
    project, error = socket_project(payload)
    if error:
        return {"error": error}
    assert project is not None
    filename = payload.get("filename")
    if not isinstance(filename, str) or not is_valid_filename(filename):
        return {"error": "Invalid project file name."}

    sid = request.sid
    key = (project["id"], filename)
    with _state_lock:
        owner_sid = _file_locks.get(key)
        if owner_sid is not None and owner_sid != sid:
            owner = _socket_clients.get(owner_sid)
            owner_name = owner["username"] if owner else "Another collaborator"
            return {"error": f"{owner_name} is editing this file."}
        if any(
            run.get("project_id") == project["id"]
            and run.get("filename") == filename
            for run in _terminal_runs.values()
        ):
            return {"error": "Wait for this program to finish before deleting the file."}

        file_code = None
        workspace_file = None
        removed_workspace_file = False
        try:
            with database() as connection:
                row = connection.execute(
                    "SELECT code FROM project_files "
                    "WHERE project_id = ? AND filename = ?",
                    (project["id"], filename),
                ).fetchone()
                if row is None:
                    return {"error": "That project file does not exist."}

                file_count = connection.execute(
                    "SELECT COUNT(*) FROM project_files WHERE project_id = ?",
                    (project["id"],),
                ).fetchone()[0]
                if file_count <= 1:
                    return {"error": "A workspace must keep at least one file."}

                file_code = row["code"]
                workspace_file = project_directory(project["id"]) / filename
                if workspace_file.is_symlink():
                    raise OSError("Refusing to delete through a symbolic link.")
                if workspace_file.exists():
                    if not workspace_file.is_file():
                        raise OSError("Project file path is not a regular file.")
                    workspace_file.unlink()
                    removed_workspace_file = True

                cursor = connection.execute(
                    "DELETE FROM project_files "
                    "WHERE project_id = ? AND filename = ?",
                    (project["id"], filename),
                )
                if cursor.rowcount != 1:
                    raise sqlite3.DatabaseError(
                        "Project file disappeared during deletion."
                    )
        except (OSError, ValueError, sqlite3.Error):
            if removed_workspace_file and file_code is not None:
                try:
                    write_workspace_file(project["id"], filename, file_code)
                except (OSError, ValueError):
                    logger.exception(
                        "Could not restore %s in project %s after a failed deletion",
                        filename,
                        project["id"],
                    )
                    return {
                        "error": (
                            "Deletion failed and the workspace copy could not be "
                            "restored. Check the server logs."
                        )
                    }
            logger.exception(
                "Could not delete %s from project %s",
                filename,
                project["id"],
            )
            return {"error": "The project file could not be deleted."}

        if _file_locks.get(key) == sid:
            del _file_locks[key]
        client = _socket_clients.get(sid)
        if client and client.get("active_file") == filename:
            client["active_file"] = None

    socketio.emit(
        "file_deleted",
        {"filename": filename},
        to=project["room_id"],
    )
    broadcast_editors(project)
    return {"ok": True, "filename": filename}


@socketio.on("file_change")
def change_file(payload: Any):
    project, error = socket_project(payload)
    if error:
        return {"error": error}
    assert project is not None
    if not isinstance(payload, dict):
        return {"error": "Invalid file update."}
    filename = payload.get("filename")
    code = payload.get("code")
    if not isinstance(filename, str) or not is_valid_filename(filename):
        return {"error": "Invalid project file name."}
    if not isinstance(code, str) or len(code.encode("utf-8")) > MAX_FILE_SIZE:
        return {"error": "File content must be 1 MB or smaller."}

    sid = request.sid
    with _state_lock:
        if _file_locks.get((project["id"], filename)) != sid:
            return {"error": "You do not have edit access to this file."}

    try:
        with database() as connection:
            cursor = connection.execute(
                "UPDATE project_files SET code = ? "
                "WHERE project_id = ? AND filename = ?",
                (code, project["id"], filename),
            )
            if cursor.rowcount == 0:
                return {"error": "That project file does not exist."}
            write_workspace_file(project["id"], filename, code)
    except (OSError, ValueError):
        logger.exception("Could not save %s in project %s", filename, project["id"])
        return {"error": "The file could not be saved to this computer."}

    socketio.emit(
        "file_update",
        {"filename": filename, "code": code},
        to=project["room_id"],
        skip_sid=sid,
    )
    return {"ok": True}


def available_executable(name: str) -> str:
    executable = shutil.which(name)
    if executable is None:
        raise ValueError(f"{name} is required to run this file but is not installed.")
    return executable


def build_run_command(
    project_id: int, filename: str
) -> tuple[list[str], tempfile.TemporaryDirectory[str] | None]:
    extension = Path(filename).suffix.lower()
    source = project_directory(project_id) / filename
    if extension == ".py":
        return [sys.executable, "-u", str(source)], None
    if extension == ".js":
        return [available_executable("node"), str(source)], None
    if extension == ".php":
        return [available_executable("php"), str(source)], None
    if extension == ".rb":
        return [available_executable("ruby"), str(source)], None
    if extension == ".go":
        return [available_executable("go"), "run", str(source)], None
    if extension in {".c", ".cpp"}:
        compiler_name = "gcc" if extension == ".c" else "g++"
        temporary_directory = tempfile.TemporaryDirectory(prefix="codecollab-build-")
        executable = Path(temporary_directory.name) / (
            "program.exe" if os.name == "nt" else "program"
        )
        startup_header = Path(temporary_directory.name) / "codecollab_startup.h"
        standard = "-std=c17" if extension == ".c" else "-std=c++17"
        try:
            startup_header.write_text(
                "#include <stdio.h>\n"
                "__attribute__((constructor)) static void "
                "codecollab_unbuffer_stdout(void) {\n"
                "    setvbuf(stdout, NULL, _IONBF, 0);\n"
                "}\n",
                encoding="ascii",
            )
            result = subprocess.run(
                [
                    available_executable(compiler_name),
                    "-include",
                    str(startup_header),
                    standard,
                    "-O0",
                    str(source),
                    "-o",
                    str(executable),
                ],
                cwd=project_directory(project_id),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=MAX_BUILD_SECONDS,
                check=False,
            )
        except (OSError, ValueError, subprocess.TimeoutExpired) as error:
            temporary_directory.cleanup()
            if isinstance(error, subprocess.TimeoutExpired):
                raise ValueError("Compilation exceeded the 20-second limit.") from error
            raise
        if result.returncode != 0:
            temporary_directory.cleanup()
            details = (result.stdout + result.stderr).strip()
            raise ValueError(details or "Compilation failed.")
        return [str(executable)], temporary_directory
    if extension == ".java":
        compiler = available_executable("javac")
        java = available_executable("java")
        temporary_directory = tempfile.TemporaryDirectory(prefix="codecollab-build-")
        try:
            result = subprocess.run(
                [compiler, "-d", temporary_directory.name, str(source)],
                cwd=project_directory(project_id),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=MAX_BUILD_SECONDS,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            temporary_directory.cleanup()
            if isinstance(error, subprocess.TimeoutExpired):
                raise ValueError("Compilation exceeded the 20-second limit.") from error
            raise
        if result.returncode != 0:
            temporary_directory.cleanup()
            details = (result.stdout + result.stderr).strip()
            raise ValueError(details or "Compilation failed.")
        return [
            java,
            "-cp",
            temporary_directory.name,
            Path(filename).stem,
        ], temporary_directory
    raise ValueError(f"Running {extension or 'this file type'} is not supported.")


def restricted_environment(project_dir: Path) -> dict[str, str]:
    environment = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONIOENCODING": "utf-8",
        "PYTHONUNBUFFERED": "1",
        "HOME": str(project_dir),
        "USERPROFILE": str(project_dir),
    }
    for key in ("SYSTEMROOT", "WINDIR", "TEMP", "TMP"):
        if key in os.environ:
            environment[key] = os.environ[key]
    return environment


def stream_terminal_output(run_id: str) -> None:
    with _state_lock:
        run = _terminal_runs.get(run_id)
    if run is None:
        return
    process: subprocess.Popen[bytes] = run["process"]
    output = process.stdout
    if output is None:
        return
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    bytes_sent = 0
    truncated = False
    try:
        while bytes_sent < MAX_TERMINAL_OUTPUT:
            remaining = MAX_TERMINAL_OUTPUT - bytes_sent
            chunk = output.read1(min(4096, remaining + 1))
            if not chunk:
                break
            accepted = chunk[:remaining]
            bytes_sent += len(accepted)
            text = decoder.decode(accepted)
            if text:
                socketio.emit(
                    "terminal_output",
                    {"run_id": run_id, "text": text},
                    to=run["sid"],
                )
            if len(chunk) > remaining:
                truncated = True
                process.kill()
                break
        if bytes_sent >= MAX_TERMINAL_OUTPUT:
            truncated = True
            process.kill()
        final_text = decoder.decode(b"", final=True)
        if final_text:
            socketio.emit(
                "terminal_output",
                {"run_id": run_id, "text": final_text},
                to=run["sid"],
            )
    except OSError:
        logger.exception("Could not stream output from run %s", run_id)
    finally:
        if truncated:
            socketio.emit(
                "terminal_output",
                {
                    "run_id": run_id,
                    "text": "\nOutput limit reached; the program was stopped.\n",
                },
                to=run["sid"],
            )


def monitor_terminal_run(run_id: str) -> None:
    with _state_lock:
        run = _terminal_runs.get(run_id)
    if run is None:
        return
    process: subprocess.Popen[bytes] = run["process"]
    error = None
    try:
        exit_code = process.wait(timeout=MAX_RUN_SECONDS)
    except subprocess.TimeoutExpired:
        process.kill()
        exit_code = process.wait()
        error = f"Program exceeded the {MAX_RUN_SECONDS}-second time limit."
    output_thread: threading.Thread = run["output_thread"]
    output_thread.join(timeout=2)
    temporary_directory = run.get("temporary_directory")
    if temporary_directory is not None:
        temporary_directory.cleanup()

    with _state_lock:
        _terminal_runs.pop(run_id, None)
        if _runs_by_client.get(run["sid"]) == run_id:
            del _runs_by_client[run["sid"]]
    socketio.emit(
        "terminal_finished",
        {"run_id": run_id, "exit_code": exit_code, "error": error},
        to=run["sid"],
    )


@socketio.on("terminal_run")
def run_terminal(payload: Any):
    project, error = socket_project(payload)
    if error:
        return {"error": error}
    assert project is not None
    if not isinstance(payload, dict) or payload.get("project_id") != project["id"]:
        return {"error": "Invalid project run request."}
    filename = payload.get("filename")
    if not isinstance(filename, str) or not is_valid_filename(filename):
        return {"error": "Invalid project file name."}
    sid = request.sid
    with _state_lock:
        if sid in _runs_by_client:
            active_run_id = _runs_by_client[sid]
            active_run = _terminal_runs.get(active_run_id)
            if active_run and active_run.get("filename") == filename:
                return {"run_id": active_run_id}
            return {"error": "Wait for your current program to finish first."}
        if len(_runs_by_client) >= MAX_CONCURRENT_RUNS:
            return {"error": "The server is busy running other programs."}
        _runs_by_client[sid] = ""

    temporary_directory = None
    try:
        files = project_file_map(project["id"])
        if filename not in files:
            raise ValueError("That project file does not exist.")
        command, temporary_directory = build_run_command(project["id"], filename)
    except (OSError, ValueError) as error:
        with _state_lock:
            if _runs_by_client.get(sid) == "":
                _runs_by_client.pop(sid, None)
        return {"error": str(error)}

    with _state_lock:
        if _runs_by_client.get(sid) != "":
            if temporary_directory is not None:
                temporary_directory.cleanup()
            return {"error": "The connection closed before the program could start."}

    try:
        process = subprocess.Popen(
            command,
            cwd=project_directory(project["id"]),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=restricted_environment(project_directory(project["id"])),
            creationflags=(
                subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
            ),
            start_new_session=os.name != "nt",
        )
    except OSError as error:
        if temporary_directory is not None:
            temporary_directory.cleanup()
        with _state_lock:
            _runs_by_client.pop(sid, None)
        logger.exception("Could not start %s", filename)
        return {"error": f"The program could not be started: {error}"}

    run_id = uuid.uuid4().hex
    output_thread = threading.Thread(
        target=stream_terminal_output,
        args=(run_id,),
        daemon=True,
    )
    with _state_lock:
        _terminal_runs[run_id] = {
            "sid": sid,
            "project_id": project["id"],
            "filename": filename,
            "process": process,
            "output_thread": output_thread,
            "temporary_directory": temporary_directory,
        }
        _runs_by_client[sid] = run_id
    output_thread.start()
    socketio.start_background_task(monitor_terminal_run, run_id)
    return {"run_id": run_id}


@socketio.on("terminal_input")
def terminal_input(payload: Any):
    if not isinstance(payload, dict):
        return {"error": "Invalid terminal input."}
    run_id = payload.get("run_id")
    line = payload.get("line")
    if not isinstance(run_id, str) or not isinstance(line, str):
        return {"error": "Invalid terminal input."}
    if len(line) > MAX_TERMINAL_INPUT:
        return {"error": "Terminal input must be 10,000 characters or fewer."}
    with _state_lock:
        run = _terminal_runs.get(run_id)
    if run is None or run["sid"] != request.sid:
        return {"error": "That terminal session is no longer available."}
    process: subprocess.Popen[bytes] = run["process"]
    if process.stdin is None or process.poll() is not None:
        return {"error": "The program is no longer accepting input."}
    try:
        process.stdin.write((line + "\n").encode("utf-8"))
        process.stdin.flush()
    except (BrokenPipeError, OSError):
        return {"error": "The program is no longer accepting input."}
    return {"ok": True}


@socketio.on("terminal_stop")
def stop_terminal(payload: Any):
    if not isinstance(payload, dict):
        return {"error": "Invalid terminal stop request."}
    run_id = payload.get("run_id")
    if not isinstance(run_id, str):
        return {"error": "Invalid terminal stop request."}
    with _state_lock:
        run = _terminal_runs.get(run_id)
    if run is None or run["sid"] != request.sid:
        return {"error": "That terminal session is no longer available."}
    try:
        run["process"].kill()
    except (OSError, ProcessLookupError):
        return {"error": "The program is already stopping."}
    return {"ok": True}


@socketio.on("disconnect")
def disconnect():
    sid = request.sid
    with _state_lock:
        _socket_users.pop(sid, None)
        client = _socket_clients.pop(sid, None)
        if client:
            filename = client.get("active_file")
            key = (client["project_id"], filename)
            if filename and _file_locks.get(key) == sid:
                del _file_locks[key]
        run_id = _runs_by_client.pop(sid, None)
        run = _terminal_runs.get(run_id) if run_id else None

    if client:
        project = get_project(client["project_id"])
        if project:
            broadcast_editors(project)
            socketio.emit(
                "user_list",
                [
                    other["username"]
                    for other in clients_in_project(project["id"])
                ],
                to=project["room_id"],
            )
    if run:
        run["process"].kill()


@app.errorhandler(413)
def request_too_large(error):
    status = error.code if isinstance(error, HTTPException) else 413
    return json_error("Request content is too large.", status or 413)


@app.errorhandler(Exception)
def handle_unexpected_error(error):
    if isinstance(error, HTTPException):
        if request.path.startswith("/api/"):
            return json_error(error.description, error.code or 500)
        return error
    logger.exception("Application request failed")
    if request.path.startswith("/api/"):
        return json_error("The server could not complete the request.", 500)
    return "The server could not complete the request.", 500


initialize_database()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    socketio.run(
        app,
        host="0.0.0.0",
        port=port,
        debug=False,
        allow_unsafe_werkzeug=True,
    )