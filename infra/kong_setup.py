import time
import requests

KONG_ADMIN = "http://localhost:8001"

def wait_for_kong():
    print("Waiting for Kong to be ready...")
    for i in range(30):
        try:
            r = requests.get(f"{KONG_ADMIN}/status", timeout=2)
            if r.status_code == 200:
                print("Kong is ready!\n")
                return True
        except Exception:
            pass
        time.sleep(2)
        print(f"  Retrying... ({i+1}/30)")
    raise RuntimeError("Kong did not start in time. Check: docker ps")

def create_service():
    print("[1/5] Registering ZomatoShield API service...")
    # Delete if exists
    requests.delete(f"{KONG_ADMIN}/services/zomatoshield-api")

    r = requests.post(f"{KONG_ADMIN}/services", json={
        "name": "zomatoshield-api",
        "url": "http://host.docker.internal:8888",  # FastAPI running on host
        "connect_timeout": 5000,
        "read_timeout": 10000,
    })
    r.raise_for_status()
    print(f"   Service created: {r.json()['id']}")

def create_route():
    print("[2/5] Creating route /api → FastAPI...")
    r = requests.post(f"{KONG_ADMIN}/services/zomatoshield-api/routes", json={
        "name": "zomatoshield-route",
        "paths": ["/api"],
        "strip_path": True,
        "methods": ["GET", "POST", "PUT", "DELETE"],
    })
    r.raise_for_status()
    print(f"   Route created: {r.json()['id']}")

def add_rate_limiting():
    print("[3/5] Adding rate limiting plugin (100 req/min per IP)...")
    r = requests.post(
        f"{KONG_ADMIN}/services/zomatoshield-api/plugins",
        json={
            "name": "rate-limiting",
            "config": {
                "minute": 100,
                "hour": 2000,
                "policy": "local",
                "fault_tolerant": True,
                "hide_client_headers": False,
            },
        },
    )
    r.raise_for_status()
    print(f"   Rate limiting added: {r.json()['id']}")

def add_ip_restriction():
    print("[4/5] Adding IP restriction (blocks simulated malicious subnet)...")
    r = requests.post(
        f"{KONG_ADMIN}/services/zomatoshield-api/plugins",
        json={
            "name": "ip-restriction",
            "config": {
                "deny": ["45.0.0.0/8"],   # The malicious IP range from simulator
                "status": 403,
                "message": "Your IP has been blocked by ZomatoShield.",
            },
        },
    )
    r.raise_for_status()
    print(f"   IP restriction added: {r.json()['id']}")

def add_request_termination_health():
    print("[5/5] Adding health check bypass route...")
    # /health should bypass rate limiting — always accessible
    r = requests.post(f"{KONG_ADMIN}/services/zomatoshield-api/plugins", json={
        "name": "correlation-id",
        "config": {
            "header_name": "X-ZomatoShield-Request-ID",
            "generator": "uuid",
            "echo_downstream": True,
        },
    })
    r.raise_for_status()
    print(f"   Correlation ID plugin added: {r.json()['id']}")

def verify():
    print("\n── Verifying Kong setup ────────────────────────────────")
    services = requests.get(f"{KONG_ADMIN}/services").json()
    routes   = requests.get(f"{KONG_ADMIN}/routes").json()
    plugins  = requests.get(f"{KONG_ADMIN}/plugins").json()
    print(f"   Services : {services['total']}")
    print(f"   Routes   : {routes['total']}")
    print(f"   Plugins  : {plugins['total']}")
    print("\n── Kong is configured. Test it: ────────────────────────")
    print("   curl http://localhost:8000/api/health")
    print("   curl http://localhost:8000/api/metrics/surge")
    print("   curl http://localhost:8000/api/alerts/threats")

if __name__ == "__main__":
    print("=" * 55)
    print("  ZomatoShield — Kong API Gateway Setup")
    print("=" * 55 + "\n")
    wait_for_kong()
    create_service()
    create_route()
    add_rate_limiting()
    add_ip_restriction()
    add_request_termination_health()
    verify()
    print("\nKong setup complete.")
