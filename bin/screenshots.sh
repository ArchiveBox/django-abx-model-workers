#!/usr/bin/env bash
# Run under xvfb-run with the installed wheel.
set -euo pipefail
out=$(realpath "$1")
inventory=$(realpath tests/inventory)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
django-admin startproject packages
cd packages
cp -r "$inventory" .
echo 'INSTALLED_APPS.append("inventory")' >> packages/settings.py
uv run python manage.py migrate --run-syncdb --no-input -v 0

# X can map the window before the shell accepts keystrokes. Wait for Python
# itself, both at startup and after each database operation.
wait_for_prompt() {
    local deadline=$((SECONDS + 15))
    while true; do
        if (( SECONDS >= deadline )) || ! kill -0 "$term" 2>/dev/null || grep -aqs Traceback "$work/terminal.log"; then
            cat "$work/terminal.log" >&2
            exit 1
        fi
        if [[ -f "$work/terminal.log" && $(grep -aoF '>>> ' "$work/terminal.log" | wc -l) -ge $1 ]]; then
            return
        fi
        sleep 0.05
    done
}

send() {
    local prompts
    prompts=$(grep -aoF '>>> ' "$work/terminal.log" | wc -l)
    xdotool type --delay 1 -- "$1"
    xdotool key Return
    wait_for_prompt "$((prompts + 1))"
}

export PYTHON_BASIC_REPL=1 DJANGO_SETTINGS_MODULE=packages.settings
xterm -u8 +lc -fa 'DejaVu Sans Mono' -fs 13 -geometry 98x14 -b 20 \
    -fg '#e2e8f0' -bg '#101923' -xrm 'XTerm*color10: #75d8a6' \
    -xrm 'XTerm*color14: #63d7ed' -xrm 'XTerm*color3: #f5cc72' \
    -e script -qefc 'exec uv run python -q' "$work/terminal.log" &
term=$!
wait_for_prompt 1
window=$(xdotool search --onlyvisible --pid "$term" | head -1)
xdotool windowfocus "$window"
send 'import django; django.setup()'
send 'from pathlib import Path'
send 'from django_abx_model_workers.scanner import Scanner'
send 'from inventory.models import Package, find_packages'
send 'scan = Scanner(Path("packages.json"), lambda: [find_packages], budget=4)'
send 'scan()'
send 'list(Package.get_queue().values_list("name", flat=True))'
send 'Package.status_counts()'
send 'django_pkg = Package.objects.get(name="Django")'
send 'django_pkg.pause()'
sleep 0.1
import -window "$window" "$out/scanner.png"
xdotool windowsize --sync --usehints "$window" 98 14
xdotool key ctrl+l
sleep 0.1
send 'Package.status_counts()'
send 'from django_abx_model_workers.scheduler import run_pending'
send 'from inventory.models import run_next'
send 'run_pending(run_next)'
send 'rows = Package.objects.order_by("name")'
send 'dict(rows.values_list("name", "status"))'
send 'django_pkg.resume()'
send 'list(Package.get_queue().values_list("name", flat=True))'
sleep 0.1
import -window "$window" "$out/pause.png"
xdotool windowsize --sync --usehints "$window" 90 15
xdotool key ctrl+l
sleep 0.1
send 'run_pending(run_next)'
send 'Package.status_counts()'
send 'from pprint import pprint'
send 'pprint(list(rows.values_list("name", "version", "files")))'
send 'Package.get_queue().exists()'
send 'Package.objects.get(name="Django").claim_processing_lock()'
sleep 0.1
import -window "$window" "$out/finished.png"
xdotool key ctrl+d
wait "$term"
