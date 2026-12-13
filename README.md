# CodeCollab

CodeCollab is a Flask and Socket.IO app for editing project files together,
creating and deleting workspace files (each workspace keeps at least one),
running supported programs, and previewing web projects.

Users sign in with a local username and password. Passwords are stored as
one-way hashes, and all signed-in users share the project library.
The development server uses HTTP; use it only on a trusted network and do not
reuse a password from another service.

## Run locally

From the project directory in PowerShell:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python main.py
```

Open `http://127.0.0.1:5000`. Set the `PORT` environment variable to use a
different port. Set `FLASK_SECRET_KEY` in the environment or `.env` file to
keep login sessions valid across server restarts.

Running compiled or interpreted files requires the corresponding runtime to
be installed and available on `PATH`: GCC/G++, Node.js, Go, Java, PHP, or
Ruby. Python files use the interpreter running the server.

## Project layout

- `main.py` — Flask routes, Socket.IO events, persistence, and program runner.
- `templates/` — dashboard and editor page templates.
- `static/` — dashboard/editor JavaScript and stylesheets.
- `DataBase/database.sql` — database schema.
- `DataBase/collab.db` — persistent project and file records.
- `project-workspaces/<project-id>/` — local copies of project files.

Keep the database and `project-workspaces/` contents to preserve projects.
The `.venv/` and `venv/` directories are local Python environments and are
not application source.

## Running project code

Programs run on this computer with the server process's permissions. Run only
code you trust. The Flask server listens on all network interfaces for LAN
collaboration, so use it only on a trusted network.
