import atexit
import logging
import os
import signal
import threading
import time
import webbrowser
from flask import Flask, Response, jsonify, render_template, request

from native_manager import NativeClusterManager
from network_utils import (
    get_firewall_commands,
    get_live_connections,
    inspect_cluster_ports,
    kill_process_by_pid,
    test_master_connectivity,
)

# Redam log HTTP polling di terminal agar tetap bersih
logging.getLogger("werkzeug").setLevel(logging.WARNING)

app = Flask(__name__)
manager = NativeClusterManager()

FAVICON_SVG = (
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">'
    '<rect width="64" height="64" rx="14" fill="#0f172a"/>'
    '<path d="M18 42 L32 18 L46 42 Z" fill="#38bdf8"/>'
    '<circle cx="32" cy="36" r="5" fill="#0f172a"/>'
    "</svg>"
)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/favicon.ico")
def favicon():
    return Response(FAVICON_SVG, mimetype="image/svg+xml")


@app.route("/api/config", methods=["GET", "POST"])
def api_config():
    if request.method == "POST":
        data = request.get_json(silent=True) or {}
        saved = manager.save_config(data)
        return jsonify({"ok": True, "config": saved})
    return jsonify({"ok": True, "config": manager.config})


@app.route("/api/status")
def api_status():
    role = request.args.get("role") or None
    master_ip = request.args.get("master_ip") or None
    return jsonify(manager.get_status(role_param=role, master_ip_param=master_ip))


@app.route("/api/runtime/setup", methods=["POST"])
def api_runtime_setup():
    ok, msg = manager.setup_runtime_async()
    return jsonify({"ok": ok, "message": msg}), (200 if ok else 400)


@app.route("/api/cluster/start", methods=["POST"])
def api_cluster_start():
    data = request.get_json(silent=True) or {}
    ok, msg = manager.start_cluster(data)
    return jsonify({"ok": ok, "message": msg}), (200 if ok else 400)


@app.route("/api/cluster/stop", methods=["POST"])
def api_cluster_stop():
    ok, msg = manager.stop_cluster()
    return jsonify({"ok": ok, "message": msg})


@app.route("/api/service/restart", methods=["POST"])
def api_service_restart():
    data = request.get_json(silent=True) or {}
    service = data.get("service", "")
    ok, msg = manager.restart_service(service)
    return jsonify({"ok": ok, "message": msg}), (200 if ok else 400)


@app.route("/api/network")
def api_network():
    managed_pids = manager.get_managed_pids()
    return jsonify({
        "ports": inspect_cluster_ports(managed_pids),
        "connections": get_live_connections(),
        "firewall": get_firewall_commands(),
    })


@app.route("/api/network/kill", methods=["POST"])
def api_network_kill():
    data = request.get_json(silent=True) or {}
    pid = data.get("pid")
    if pid is None:
        return jsonify({"ok": False, "message": "PID wajib diisi."}), 400
    ok, msg = kill_process_by_pid(int(pid))
    manager.log("WARN" if ok else "ERROR", msg, service="network")
    return jsonify({"ok": ok, "message": msg}), (200 if ok else 400)


@app.route("/api/network/test-master", methods=["POST"])
def api_test_master():
    data = request.get_json(silent=True) or {}
    master_ip = (data.get("master_ip") or "").strip()
    if not master_ip:
        return jsonify({"ok": False, "message": "Isi IP Master terlebih dahulu."}), 400
    results = test_master_connectivity(master_ip)
    ok_count = sum(1 for r in results if r["ok"])
    manager.log(
        "SUCCESS" if ok_count == len(results) else "WARN",
        f"Test koneksi ke Master {master_ip}: {ok_count}/{len(results)} port terbuka.",
        service="network",
    )
    return jsonify({"ok": True, "master_ip": master_ip, "results": results})


@app.route("/api/logs")
def api_logs():
    service = request.args.get("service", "all")
    search = request.args.get("q", "")
    return jsonify({"logs": manager.get_logs(service=service, search=search)})


@app.route("/api/logs/clear", methods=["POST"])
def api_logs_clear():
    manager.clear_logs()
    return jsonify({"ok": True})


@app.route("/api/logs/export")
def api_logs_export():
    service = request.args.get("service", "all")
    content = manager.export_logs_text(service=service)
    return Response(
        content,
        mimetype="text/plain; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename=bigdata-{service}.log"},
    )


@app.route("/api/app/shutdown", methods=["POST"])
def api_shutdown():
    def _exit_later():
        time.sleep(0.5)
        manager.stop_cluster()
        os._exit(0)

    threading.Thread(target=_exit_later, daemon=True).start()
    return jsonify({"ok": True, "message": "Menghentikan seluruh layanan & menutup aplikasi..."})


def _cleanup(*_args):
    manager.stop_cluster()


atexit.register(_cleanup)
signal.signal(signal.SIGINT, lambda s, f: (_cleanup(), os._exit(0)))
signal.signal(signal.SIGTERM, lambda s, f: (_cleanup(), os._exit(0)))


if __name__ == "__main__":
    host = os.environ.get("BIGDATA_HOST", "127.0.0.1")
    port = int(os.environ.get("BIGDATA_PORT", "9000"))
    url = f"http://127.0.0.1:{port}"
    print(f"BigData Control Panel berjalan di {url}")
    threading.Timer(1.0, lambda: webbrowser.open(url)).start()
    app.run(host=host, port=port, debug=False, threaded=True)