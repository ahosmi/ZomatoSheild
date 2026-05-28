import subprocess
import sys
import time
import argparse
import signal
import os

SURGE_MODES = ["normal", "cricket_surge", "rain_surge", "friday_night", "ddos_attack"]

BANNER = """
╔══════════════════════════════════════════════════════╗
║           ZomatoShield AI Platform                   ║
║   Real-Time Surge Intelligence & Zero-Trust Security ║
╚══════════════════════════════════════════════════════╝
"""

processes = []

def start(name, cmd, delay=0):
    """Start a subprocess, optionally after a delay."""
    if delay:
        print(f"  Waiting {delay}s before starting {name}...")
        time.sleep(delay)
    print(f"  ▶  Starting {name}...")
    p = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    processes.append((name, p))
    return p

def stream_output(name, proc):
    """Non-blocking: print output lines prefixed with component name."""
    import threading
    def _read():
        for line in proc.stdout:
            print(f"[{name}] {line}", end="")
    t = threading.Thread(target=_read, daemon=True)
    t.start()

def shutdown(sig, frame):
    print("\n\nShutting down all ZomatoShield components...")
    for name, p in processes:
        print(f"  ■  Stopping {name}...")
        p.terminate()
    sys.exit(0)

signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

def main(surge_mode):
    print(BANNER)
    print(f"  Surge Mode : {surge_mode.upper()}")
    print(f"  Python     : {sys.executable}")
    print()

    # ── 1. FastAPI backend ─────────────────────────────────────────────────────
    api = start(
        "FastAPI",
        [sys.executable, "-m", "uvicorn", "api.main:app",
         "--host", "0.0.0.0", "--port", "8888", "--reload"],
    )
    stream_output("FastAPI", api)
    time.sleep(3)

    # ── 2. Simulator ───────────────────────────────────────────────────────────
    sim = start(
        f"Simulator[{surge_mode}]",
        [sys.executable, "simulator/simulator.py", "--mode", surge_mode],
        delay=2,
    )
    stream_output("Simulator", sim)

    # ── 3. Spark Processor ─────────────────────────────────────────────────────
    spark = start(
        "Spark",
        [sys.executable, "spark/spark_processor.py"],
        delay=5,
    )
    stream_output("Spark", spark)

    # ── 4. Cosmos DB Writer ────────────────────────────────────────────────────
    cosmos = start(
        "CosmosWriter",
        [sys.executable, "storage/cosmos_writer.py"],
        delay=15,   
    )
    stream_output("CosmosWriter", cosmos)

    # ── 5. ADLS Writer ─────────────────────────────────────────────────────────
    adls = start(
        "ADLSWriter",
        [sys.executable, "storage/adls_writer.py"],
        delay=5,
    )
    stream_output("ADLSWriter", adls)

    # ── 6. Power BI CSV Exporter ───────────────────────────────────────────────
    pbi = start(
        "PowerBI-Exporter",
        [sys.executable, "dashboard/powerbi_exporter.py"],
        delay=5,
    )
    stream_output("PowerBI-Exporter", pbi)

    print("\n" + "=" * 55)
    print("  All components running.")
    print(f"  FastAPI  → http://localhost:8888/docs")
    print(f"  Kong     → http://localhost:8000/api/health")
    print(f"  Kafka UI → http://localhost:8080")
    print(f"  Power BI → open ./powerbi_data/*.csv in Power BI Desktop")
    print("  Press Ctrl+C to stop everything.")
    print("=" * 55 + "\n")

    # monitor child processes
    while True:
        for name, p in processes:
            if p.poll() is not None:
                print(f"\n[WARNING] {name} exited with code {p.returncode}. Restart manually if needed.")
        time.sleep(10)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ZomatoShield Master Launcher")
    parser.add_argument(
        "--mode",
        choices=SURGE_MODES,
        default="normal",
        help="Surge mode for the simulator",
    )
    args = parser.parse_args()
    main(args.mode)
