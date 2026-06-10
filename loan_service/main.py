from __future__ import annotations

import os
from datetime import datetime

import requests
from bson import ObjectId
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from pymongo import MongoClient

from rabbitmq import publish_event

app = FastAPI(title="Loan Service")

BOOK_SERVICE_URL = os.getenv("BOOK_SERVICE_URL", "http://localhost:8001")
USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://localhost:8000")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "microservice")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "microservice123")
RABBITMQ_QUEUE = os.getenv("RABBITMQ_QUEUE", "book_events")
RABBITMQ_MANAGEMENT_PORT = os.getenv("RABBITMQ_MANAGEMENT_PORT", "15672")

client = MongoClient(MONGO_URL)
loan_collection = client["loan_db"]["loans"]
event_collection = client["loan_db"]["events"]


class LoanRequest(BaseModel):
    user_id: str
    book_id: str
    due_date: str | None = None


class UserCreate(BaseModel):
    name: str
    email: str


class BookCreate(BaseModel):
    title: str
    author: str
    year: int | None = None
    user_id: str | None = None


def now_iso():
    return datetime.utcnow().replace(microsecond=0).isoformat() + "Z"


def serialize_doc(doc):
    if doc is None:
        return None
    doc = dict(doc)
    if "_id" in doc:
        doc["id"] = str(doc.pop("_id"))
    return doc


def get_json(url):
    response = requests.get(url, timeout=5)
    response.raise_for_status()
    return response.json()


def post_json(url, payload):
    response = requests.post(url, json=payload, timeout=5)
    response.raise_for_status()
    return response.json()


def delete_json(url):
    response = requests.delete(url, timeout=5)
    response.raise_for_status()
    return response.json()


def request_health(url):
    try:
        response = requests.get(url, timeout=5)
        return response.ok
    except requests.RequestException:
        return False


def rabbitmq_management_url(path):
    return f"http://{RABBITMQ_HOST}:{RABBITMQ_MANAGEMENT_PORT}{path}"


def safe_number(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


RABBITMQ_HISTORY_LIMIT = 12
RABBITMQ_HISTORY = []
RABBITMQ_LAST_RAW = None
SIMULATED_DOWN = {
    "book": False,
    "user": False,
}


def simulate_service_down(service: str, down: bool):
    if service not in SIMULATED_DOWN:
        raise ValueError(f"Unknown service: {service}")

    SIMULATED_DOWN[service] = down
    return {"service": service, "down": down}


def is_simulated_down(service: str):
    return bool(SIMULATED_DOWN.get(service, False))


def append_rabbitmq_history(current_stats, now):
    global RABBITMQ_HISTORY, RABBITMQ_LAST_RAW

    if RABBITMQ_LAST_RAW is None:
        sample = {
            "timestamp": now_iso(),
            "publish": 0.0,
            "deliver_get": 0.0,
            "ack": 0.0,
            "redeliver": 0.0,
        }
    else:
        elapsed = max((now - RABBITMQ_LAST_RAW["timestamp"]).total_seconds(), 1)
        sample = {
            "timestamp": now_iso(),
            "publish": round(max(0.0, (current_stats["publish"] - RABBITMQ_LAST_RAW["publish"]) / elapsed), 2),
            "deliver_get": round(max(0.0, (current_stats["deliver_get"] - RABBITMQ_LAST_RAW["deliver_get"]) / elapsed), 2),
            "ack": round(max(0.0, (current_stats["ack"] - RABBITMQ_LAST_RAW["ack"]) / elapsed), 2),
            "redeliver": round(max(0.0, (current_stats["redeliver"] - RABBITMQ_LAST_RAW["redeliver"]) / elapsed), 2),
        }

    RABBITMQ_LAST_RAW = {**current_stats, "timestamp": now}
    RABBITMQ_HISTORY.append(sample)
    if len(RABBITMQ_HISTORY) > RABBITMQ_HISTORY_LIMIT:
        RABBITMQ_HISTORY = RABBITMQ_HISTORY[-RABBITMQ_HISTORY_LIMIT:]

    return sample


def book_service_unavailable_message():
    return "Buku tidak bisa dibuat karena Book Service sedang down / tidak bisa diakses"


@app.get("/")
def index():
    return HTMLResponse(
        """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Library Dashboard</title>
  <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css" rel="stylesheet">
  <link href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.3/font/bootstrap-icons.css" rel="stylesheet">
  <script src="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/js/bootstrap.bundle.min.js"></script>
  <style>
    :root {
      --primary: #2563eb;
      --primary-2: #1d4ed8;
      --bg: #f8fbff;
      --surface: rgba(255,255,255,0.88);
      --shadow: 0 18px 40px rgba(15, 23, 42, 0.08);
    }
    body {
      background:
        radial-gradient(circle at top left, rgba(59, 130, 246, 0.18), transparent 24%),
        linear-gradient(180deg, #f8fbff 0%, #eef2ff 100%);
      color: #0f172a;
    }
    .sidebar {
      min-height: 100vh;
      background: linear-gradient(180deg, #0f172a, #111827);
      position: sticky;
      top: 0;
    }
    .sidebar .nav-link {
      color: #e2e8f0;
      border-radius: 0.9rem;
      padding: 0.85rem 1rem;
      transition: 0.2s ease;
    }
    .sidebar .nav-link.active,
    .sidebar .nav-link:hover {
      background: rgba(59, 130, 246, 0.18);
      color: #fff;
    }
    .stat-card,
    .section-card {
      border: 0;
      border-radius: 1.15rem;
      box-shadow: var(--shadow);
      background: var(--surface);
      backdrop-filter: blur(6px);
    }
    .table thead th {
      background: linear-gradient(90deg, var(--primary), var(--primary-2));
      color: #fff;
      border: 0;
      font-size: 0.9rem;
    }
    .table td,
    .table th {
      vertical-align: middle;
    }
    .toast-container {
      position: fixed;
      top: 1rem;
      right: 1rem;
      z-index: 1080;
    }
    .status-dot {
      width: 12px;
      height: 12px;
      border-radius: 999px;
      display: inline-block;
      margin-right: .5rem;
    }
    .section-header {
      border-bottom: 1px solid #e2e8f0;
      margin-bottom: 1rem;
    }
    .muted-note {
      font-size: 0.9rem;
    }
    .action-btn {
      min-width: 90px;
    }
    .rabbitmq-chart-card {
      border: 1px solid rgba(37, 99, 235, 0.16);
      border-radius: 1rem;
    }
    .rabbitmq-chart-badge {
      font-size: 0.8rem;
    }
    @media (max-width: 991.98px) {
      .sidebar { min-height: auto; }
    }
  </style>
</head>
<body>
  <div class="toast-container" id="toastContainer"></div>
  <div class="container-fluid">
    <div class="row g-0">
      <div class="col-lg-2 sidebar p-3 p-lg-4 text-white">
        <div class="mb-4">
          <h4 class="fw-bold mb-1"><i class="bi bi-book-half me-2"></i>Library Hub</h4>
          <p class="text-light-emphasis small mb-0">Microservice dashboard</p>
        </div>
        <div class="nav flex-column gap-2">
          <a href="#dashboard" class="nav-link active"><i class="bi bi-speedometer2 me-2"></i>Dashboard</a>
          <a href="#loans" class="nav-link"><i class="bi bi-arrow-repeat me-2"></i>Loan</a>
          <a href="#users" class="nav-link"><i class="bi bi-people me-2"></i>Users</a>
          <a href="#books" class="nav-link"><i class="bi bi-book me-2"></i>Books</a>
          <a href="#events" class="nav-link"><i class="bi bi-activity me-2"></i>Events</a>
        </div>
        <div class="mt-4 p-3 rounded bg-dark bg-opacity-25">
          <p class="small mb-1">RabbitMQ UI</p>
          <a href="http://localhost:15672" target="_blank" class="btn btn-sm btn-outline-light w-100">Open RabbitMQ</a>
        </div>
      </div>
      <div class="col-lg-10 p-3 p-lg-4">
        <div class="d-flex flex-wrap justify-content-between align-items-center mb-4 gap-3">
          <div>
            <h2 class="fw-bold mb-1">Overview</h2>
            <p class="text-muted mb-0">Kelola layanan, buku, user, dan peminjaman dari satu tempat.</p>
          </div>
          <div class="d-flex gap-2">
            <button id="refreshBtn" class="btn btn-primary"><i class="bi bi-arrow-clockwise me-2"></i>Refresh</button>
            <button id="refreshEventsBtn" class="btn btn-outline-primary"><i class="bi bi-arrow-repeat me-2"></i>Refresh Events</button>
          </div>
        </div>

        <section id="dashboard" class="mb-4">
          <div class="row g-3 mb-3">
            <div class="col-xl-3 col-md-6">
              <div class="card stat-card h-100">
                <div class="card-body">
                  <p class="text-muted mb-1">Gateway</p>
                  <h4 class="fw-bold mb-0" id="gatewayStatusText">Checking...</h4>
                  <small id="gatewayBadge" class="badge bg-secondary">Booting</small>
                </div>
              </div>
            </div>
            <div class="col-xl-3 col-md-6">
              <div class="card stat-card h-100">
                <div class="card-body">
                  <p class="text-muted mb-1">User Service</p>
                  <h4 class="fw-bold mb-0" id="userStatusText">Checking...</h4>
                  <small id="userBadge" class="badge bg-secondary">Booting</small>
                </div>
              </div>
            </div>
            <div class="col-xl-3 col-md-6">
              <div class="card stat-card h-100">
                <div class="card-body">
                  <p class="text-muted mb-1">Book Service</p>
                  <h4 class="fw-bold mb-0" id="bookStatusText">Checking...</h4>
                  <small id="bookBadge" class="badge bg-secondary">Booting</small>
                </div>
              </div>
            </div>
            <div class="col-xl-3 col-md-6">
              <div class="card stat-card h-100">
                <div class="card-body">
                  <p class="text-muted mb-1">Loan Service</p>
                  <h4 class="fw-bold mb-0" id="loanStatusText">Checking...</h4>
                  <small id="loanBadge" class="badge bg-secondary">Booting</small>
                </div>
              </div>
            </div>
          </div>

          <div class="row g-3">
            <div class="col-md-3 col-sm-6">
              <div class="card stat-card">
                <div class="card-body">
                  <p class="text-muted mb-1">Users</p>
                  <h3 class="fw-bold mb-0" id="usersCount">0</h3>
                </div>
              </div>
            </div>
            <div class="col-md-3 col-sm-6">
              <div class="card stat-card">
                <div class="card-body">
                  <p class="text-muted mb-1">Books</p>
                  <h3 class="fw-bold mb-0" id="booksCount">0</h3>
                </div>
              </div>
            </div>
            <div class="col-md-3 col-sm-6">
              <div class="card stat-card">
                <div class="card-body">
                  <p class="text-muted mb-1">Buku Dipinjam</p>
                  <h3 class="fw-bold mb-0" id="borrowedCount">0</h3>
                </div>
              </div>
            </div>
            <div class="col-md-3 col-sm-6">
              <div class="card stat-card">
                <div class="card-body">
                  <p class="text-muted mb-1">Buku Dikembalikan</p>
                  <h3 class="fw-bold mb-0" id="returnedCount">0</h3>
                </div>
              </div>
            </div>
            <div class="col-md-3 col-sm-6 mt-3">
              <div class="card stat-card">
                <div class="card-body">
                  <p class="text-muted mb-1">Events</p>
                  <h3 class="fw-bold mb-0" id="eventsCount">0</h3>
                </div>
              </div>
            </div>
          </div>

          <div class="row g-3 mt-3">
            <div class="col-12">
              <div class="card section-card">
                <div class="card-body">
                  <div class="d-flex flex-wrap justify-content-between align-items-center gap-3">
                    <div>
                      <h5 class="mb-1">Demo service down</h5>
                      <p class="text-muted mb-0">Gunakan tombol ini untuk mensimulasikan downstream service mati tanpa mematikan container.</p>
                    </div>
                    <div class="d-flex flex-wrap gap-2">
                      <button id="demoBookServiceBtn" class="btn btn-outline-danger">Simulate Book Service Down</button>
                      <button id="demoUserServiceBtn" class="btn btn-outline-warning">Simulate User Service Down</button>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </section>

        <section class="mb-4">
          <div class="card section-card rabbitmq-chart-card">
            <div class="card-header bg-white fw-semibold d-flex justify-content-between align-items-center gap-3 flex-wrap">
              <span>RabbitMQ Queue Operations</span>
              <span id="rabbitmqStatusBadge" class="badge rabbitmq-chart-badge bg-secondary">Loading...</span>
            </div>
            <div class="card-body">
              <div id="rabbitmqMetrics"></div>
            </div>
          </div>
        </section>

        <section id="loans" class="mb-4">
          <div class="row g-4">
            <div class="col-lg-4">
              <div class="card section-card h-100">
                <div class="card-header bg-white fw-semibold">Form Loan Book</div>
                <div class="card-body">
                  <form id="loanForm">
                    <div class="mb-3">
                      <label class="form-label">User</label>
                      <select id="loanUser" class="form-select" required></select>
                    </div>
                    <div class="mb-3">
                      <label class="form-label">Book</label>
                      <select id="loanBook" class="form-select" required></select>
                    </div>
                    <div class="mb-3">
                      <label class="form-label">Tanggal Pengembalian</label>
                      <input type="date" id="loanDueDate" class="form-control" required>
                    </div>
                    <button class="btn btn-primary w-100">Pinjam Buku</button>
                  </form>
                </div>
              </div>
            </div>
            <div class="col-lg-8">
              <div class="card section-card h-100">
                <div class="card-header bg-white fw-semibold">Daftar Buku Dipinjam</div>
                <div class="card-body p-0">
                  <div class="table-responsive">
                    <table class="table table-striped mb-0">
                      <thead>
                        <tr>
                          <th>User</th>
                          <th>Books</th>
                          <th>Tanggal Pengembalian</th>
                          <th>Status</th>
                          <th>Aksi</th>
                        </tr>
                      </thead>
                      <tbody id="activeLoansBody"></tbody>
                    </table>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </section>

        <section class="mb-4">
          <div class="card section-card">
            <div class="card-header bg-white fw-semibold">Daftar Buku Dikembalikan</div>
            <div class="card-body p-0">
              <div class="table-responsive">
                <table class="table table-striped mb-0">
                  <thead>
                    <tr>
                      <th>User</th>
                      <th>Book</th>
                      <th>Tanggal Dikembalikan</th>
                      <th>Aksi</th>
                    </tr>
                  </thead>
                  <tbody id="returnedLoansBody"></tbody>
                </table>
              </div>
            </div>
          </div>
        </section>

        <section id="users" class="mb-4">
          <div class="row g-4">
            <div class="col-lg-4">
              <div class="card section-card h-100">
                <div class="card-header bg-white fw-semibold">Create User</div>
                <div class="card-body">
                  <form id="userForm">
                    <div class="mb-3">
                      <label class="form-label">Username</label>
                      <input type="text" id="userName" class="form-control" required>
                    </div>
                    <div class="mb-3">
                      <label class="form-label">Email</label>
                      <input type="email" id="userEmail" class="form-control" required>
                    </div>
                    <button class="btn btn-success w-100">Create User</button>
                  </form>
                </div>
              </div>
            </div>
            <div class="col-lg-8">
              <div class="card section-card h-100">
                <div class="card-header bg-white fw-semibold">Daftar User</div>
                <div class="card-body p-0">
                  <div class="table-responsive">
                    <table class="table table-striped mb-0">
                      <thead>
                        <tr>
                          <th>Username</th>
                          <th>Email</th>
                          <th>Aksi</th>
                        </tr>
                      </thead>
                      <tbody id="userTableBody"></tbody>
                    </table>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </section>

        <section id="books" class="mb-4">
          <div class="row g-4">
            <div class="col-lg-4">
              <div class="card section-card h-100">
                <div class="card-header bg-white fw-semibold">Create Book</div>
                <div class="card-body">
                  <form id="bookForm">
                    <div class="mb-3">
                      <label class="form-label">Title</label>
                      <input type="text" id="bookTitle" class="form-control" required>
                    </div>
                    <div class="mb-3">
                      <label class="form-label">Author</label>
                      <input type="text" id="bookAuthor" class="form-control" required>
                    </div>
                    <div class="mb-3">
                      <label class="form-label">Year</label>
                      <input type="number" id="bookYear" class="form-control">
                    </div>
                    <div class="mb-3">
                      <label class="form-label">User</label>
                      <select id="bookUser" class="form-select" required></select>
                    </div>
                    <button class="btn btn-warning w-100 text-dark">Create Book</button>
                  </form>
                </div>
              </div>
            </div>
            <div class="col-lg-8">
              <div class="card section-card h-100">
                <div class="card-header bg-white fw-semibold d-flex justify-content-between align-items-center gap-3 flex-wrap">
                  <span>Daftar Buku</span>
                  <div class="input-group input-group-sm" style="max-width: 320px;">
                    <span class="input-group-text"><i class="bi bi-search"></i></span>
                    <input id="bookSearch" type="search" class="form-control" placeholder="Cari buku...">
                  </div>
                </div>
                <div class="card-body p-0">
                  <div class="table-responsive">
                    <table class="table table-striped mb-0">
                      <thead>
                        <tr>
                          <th>Title</th>
                          <th>Author</th>
                          <th>Year</th>
                          <th>User ID</th>
                          <th>Aksi</th>
                        </tr>
                      </thead>
                      <tbody id="bookTableBody"></tbody>
                    </table>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </section>

        <section id="events">
          <div class="card section-card">
            <div class="card-header bg-white fw-semibold d-flex justify-content-between align-items-center gap-3 flex-wrap">
              <span>Event Log</span>
              <div class="input-group input-group-sm" style="max-width: 320px;">
                <span class="input-group-text"><i class="bi bi-search"></i></span>
                <input id="eventSearch" type="search" class="form-control" placeholder="Cari event...">
              </div>
            </div>
            <div class="card-body p-0">
              <div class="table-responsive">
                <table class="table table-striped mb-0">
                  <thead>
                    <tr>
                      <th>Waktu</th>
                      <th>Event</th>
                      <th>Book ID</th>
                      <th>Title</th>
                      <th>User ID</th>
                    </tr>
                  </thead>
                  <tbody id="eventTableBody"></tbody>
                </table>
              </div>
            </div>
          </div>
        </section>
      </div>
    </div>
  </div>

  <script>
    const state = {
      users: [],
      books: [],
      loans: [],
      events: [],
      statuses: {},
      rabbitmq: {
        status: 'down',
        queue: {
          name: 'book_events',
          messages: 0,
          ready: 0,
          unacked: 0,
          consumers: 0
        },
        stats: {
          publish: 0,
          deliver_get: 0,
          ack: 0,
          redeliver: 0
        },
        history: []
      }
    };

    function showToast(message, type = 'success') {
      const toastContainer = document.getElementById('toastContainer');
      const toast = document.createElement('div');
      toast.className = `toast align-items-center text-white bg-${type === 'danger' ? 'danger' : 'success'} border-0`;
      toast.setAttribute('role', 'alert');
      toast.innerHTML = `
        <div class="d-flex">
          <div class="toast-body">${message}</div>
          <button type="button" class="btn-close btn-close-white me-2 m-auto" data-bs-dismiss="toast"></button>
        </div>`;
      toastContainer.appendChild(toast);
      const bsToast = new bootstrap.Toast(toast, { delay: 3000 });
      bsToast.show();
      toast.addEventListener('hidden.bs.toast', () => toast.remove());
    }

    function formatDate(value) {
      if (!value) return '-';
      const date = new Date(value);
      if (Number.isNaN(date.getTime())) return value;
      return date.toLocaleString('id-ID');
    }

    async function api(url, options = {}) {
      try {
        const response = await fetch(url, options);
        const text = await response.text();
        let data = null;
        if (text) {
          try { data = JSON.parse(text); } catch { data = text; }
        }

        if (!response.ok) {
          const detail = typeof data === 'object' && data ? data.detail || data.message : null;
          throw new Error(detail || data || 'Request failed');
        }
        return data;
      } catch (error) {
        if (options.method === 'POST' && url.includes('/api/books')) {
          throw new Error('Buku tidak bisa dibuat karena Book Service sedang down / tidak bisa diakses');
        }
        throw error;
      }
    }

    function setStatus(label, ok) {
      const statusText = document.getElementById(label + 'StatusText');
      const badge = document.getElementById(label + 'Badge');
      statusText.textContent = ok ? 'Operational' : 'Down';
      badge.className = `badge ${ok ? 'bg-success' : 'bg-danger'}`;
      badge.textContent = ok ? 'Healthy' : 'Down';
    }

    function formatRabbitMQTime(timestamp) {
      if (!timestamp) return 'now';
      const date = new Date(timestamp);
      if (Number.isNaN(date.getTime())) return timestamp;
      return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    }

    function formatRabbitMQRate(value) {
      return Number(value || 0).toFixed(2);
    }

    function renderRabbitMQMetrics() {
      const container = document.getElementById('rabbitmqMetrics');
      const badge = document.getElementById('rabbitmqStatusBadge');
      const queue = state.rabbitmq.queue || {};
      const stats = state.rabbitmq.stats || {};
      const history = Array.isArray(state.rabbitmq.history) && state.rabbitmq.history.length
        ? state.rabbitmq.history.slice(-12)
        : [{
            timestamp: new Date().toISOString(),
            publish: Number(stats.publish) || 0,
            deliver_get: Number(stats.deliver_get) || 0,
            ack: Number(stats.ack) || 0,
            redeliver: Number(stats.redeliver) || 0
          }];
      const isUp = state.rabbitmq.status === 'ok';

      badge.className = `badge rabbitmq-chart-badge ${isUp ? 'bg-success' : 'bg-secondary'}`;
      badge.textContent = isUp ? 'Connected' : 'Unavailable';

      const series = [
        { key: 'publish', label: 'Declared', color: '#2563eb' },
        { key: 'deliver_get', label: 'Created', color: '#0f766e' },
        { key: 'ack', label: 'Deleted', color: '#16a34a' }
      ];
      const svgWidth = 760;
      const svgHeight = 290;
      const padding = 44;
      const plotWidth = svgWidth - padding * 2;
      const plotHeight = svgHeight - padding * 2;
      const maxValue = Math.max(
        0.05,
        ...history.flatMap(item => series.map(entry => Number(item[entry.key]) || 0))
      );

      const buildPath = (key) => {
        const points = history.map((item, index) => {
          const x = padding + (index * plotWidth) / Math.max(history.length - 1, 1);
          const y = padding + plotHeight - ((Number(item[key]) || 0) / maxValue) * plotHeight;
          return { x, y };
        });

        return points.map((point, index) => `${index === 0 ? 'M' : 'L'} ${point.x.toFixed(2)} ${point.y.toFixed(2)}`).join(' ');
      };

      const gridLines = [0, 1, 2].map((index) => {
        const y = padding + (plotHeight / 2) * index;
        return `<line x1="${padding}" y1="${y}" x2="${svgWidth - padding}" y2="${y}" stroke="#e2e8f0" stroke-dasharray="4 6"></line>`;
      }).join('');

      const axisLabels = history.map((item, index) => {
        const x = padding + (index * plotWidth) / Math.max(history.length - 1, 1);
        return `<text x="${x}" y="${svgHeight - 12}" text-anchor="middle" font-size="11" fill="#64748b">${formatRabbitMQTime(item.timestamp)}</text>`;
      }).join('');

      const yLabels = [0, 0.5, 1].map((tickRatio) => {
        const y = padding + plotHeight - (tickRatio * plotHeight);
        const value = tickRatio * maxValue;
        return `<text x="${padding - 12}" y="${y + 4}" text-anchor="end" font-size="11" fill="#64748b">${formatRabbitMQRate(value)}</text>`;
      }).join('');

      const seriesMarkup = series.map((entry) => {
        const path = buildPath(entry.key);
        const lastPoint = history[history.length - 1];
        const lastValue = Number(lastPoint?.[entry.key]) || 0;
        return `
          <g>
            <path d="${path}" fill="none" stroke="${entry.color}" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"></path>
            <circle cx="${padding + plotWidth}" cy="${padding + plotHeight - (lastValue / maxValue) * plotHeight}" r="4" fill="${entry.color}"></circle>
          </g>`;
      }).join('');

      const legendMarkup = series.map((entry) => `
        <span class="d-inline-flex align-items-center gap-2 me-3 mb-2">
          <span class="rounded-circle d-inline-block" style="width: 10px; height: 10px; background: ${entry.color};"></span>
          <span class="small text-muted">${entry.label}</span>
        </span>`).join('');

      if (!isUp) {
        container.innerHTML = `
          <div class="alert alert-warning mb-0">
            RabbitMQ Management tidak dapat diakses saat ini. Pastikan layanan rabbitmq berjalan dan kredensial sudah sesuai.
          </div>`;
        return;
      }

      container.innerHTML = `
        <div class="row g-3 align-items-stretch">
          <div class="col-lg-4">
            <div class="border rounded p-3 h-100">
              <p class="text-muted mb-1">Queue</p>
              <h4 class="fw-bold mb-2">${queue.name || 'book_events'}</h4>
              <div class="small text-muted">Ready: <span class="fw-semibold text-dark">${queue.ready ?? 0}</span></div>
              <div class="small text-muted">Unacked: <span class="fw-semibold text-dark">${queue.unacked ?? 0}</span></div>
              <div class="small text-muted">Consumers: <span class="fw-semibold text-dark">${queue.consumers ?? 0}</span></div>
              <div class="small text-muted">Total Messages: <span class="fw-semibold text-dark">${queue.messages ?? 0}</span></div>
              <hr>
              <div class="small text-muted">Current sample</div>
              <div class="small">Declared: <span class="fw-semibold text-dark">${formatRabbitMQRate(stats.publish)}/s</span></div>
              <div class="small">Created: <span class="fw-semibold text-dark">${formatRabbitMQRate(stats.deliver_get)}/s</span></div>
              <div class="small">Deleted: <span class="fw-semibold text-dark">${formatRabbitMQRate(stats.ack)}/s</span></div>
            </div>
          </div>
          <div class="col-lg-8">
            <div class="border rounded p-3 h-100">
              <div class="d-flex justify-content-between align-items-start gap-3 mb-3">
                <div>
                  <h5 class="mb-1">Queue operations</h5>
                  <p class="text-muted small mb-0">Per-second operations from RabbitMQ Management</p>
                </div>
                <span class="badge bg-light text-dark border">${history.length} samples</span>
              </div>
              <div class="mb-3">${legendMarkup}</div>
              <svg viewBox="0 0 ${svgWidth} ${svgHeight}" class="w-100" role="img" aria-label="RabbitMQ queue operations chart">
                <rect x="0" y="0" width="${svgWidth}" height="${svgHeight}" rx="18" fill="#f8fafc"></rect>
                ${gridLines}
                ${yLabels}
                ${seriesMarkup}
                ${axisLabels}
              </svg>
            </div>
          </div>
        </div>`;
    }

    function renderUsers() {
      const body = document.getElementById('userTableBody');
      body.innerHTML = '';
      state.users.forEach(user => {
        const row = document.createElement('tr');
        row.innerHTML = `
          <td>${user.name || user.username || '-'}</td>
          <td>${user.email || '-'}</td>
          <td>
            <button class="btn btn-sm btn-outline-danger action-btn" data-delete-user-id="${user.id}">Delete</button>
          </td>`;
        body.appendChild(row);
      });
      if (state.users.length === 0) {
        body.innerHTML = `<tr><td colspan="3" class="text-center text-muted">Belum ada user</td></tr>`;
      }
    }

    function renderBooks() {
      const body = document.getElementById('bookTableBody');
      const query = document.getElementById('bookSearch').value.trim().toLowerCase();
      const filtered = state.books.filter(book => {
        const haystack = `${book.title || ''} ${book.author || ''} ${book.user_id || ''}`.toLowerCase();
        return haystack.includes(query);
      });

      body.innerHTML = '';
      filtered.forEach(book => {
        const row = document.createElement('tr');
        row.innerHTML = `
          <td>${book.title || '-'}</td>
          <td>${book.author || '-'}</td>
          <td>${book.year ?? '-'}</td>
          <td>${book.user_id || '-'}</td>
          <td>
            <button class="btn btn-sm btn-outline-danger action-btn" data-delete-book-id="${book.id}">Delete</button>
          </td>`;
        body.appendChild(row);
      });

      if (filtered.length === 0) {
        body.innerHTML = `<tr><td colspan="5" class="text-center text-muted">Tidak ada buku yang cocok</td></tr>`;
      }
    }

    function renderLoanSelectors() {
      const loanUser = document.getElementById('loanUser');
      const loanBook = document.getElementById('loanBook');
      const bookUser = document.getElementById('bookUser');
      loanUser.innerHTML = '<option value="">Pilih user</option>';
      loanBook.innerHTML = '<option value="">Pilih buku</option>';
      bookUser.innerHTML = '<option value="">Pilih user</option>';
      state.users.forEach(user => {
        const opt = `<option value="${user.id}">${user.name || user.username}</option>`;
        loanUser.innerHTML += opt;
        bookUser.innerHTML += opt;
      });
      state.books.forEach(book => {
        loanBook.innerHTML += `<option value="${book.id}">${book.title}</option>`;
      });
    }

    function renderLoans() {
      const activeBody = document.getElementById('activeLoansBody');
      const returnedBody = document.getElementById('returnedLoansBody');
      activeBody.innerHTML = '';
      returnedBody.innerHTML = '';

      const activeLoans = state.loans.filter(item => item.status !== 'returned');
      const returnedLoans = state.loans.filter(item => item.status === 'returned');

      activeLoans.forEach(loan => {
        const row = document.createElement('tr');
        row.innerHTML = `
          <td>${loan.user_name || loan.user_id}</td>
          <td>${loan.book_title || loan.book_id}</td>
          <td>${loan.due_date || '-'}</td>
          <td><span class="badge bg-primary">Dipinjam</span></td>
          <td>
            <div class="d-flex gap-2">
              <button class="btn btn-sm btn-outline-success action-btn" data-return-id="${loan.id}">Kembalikan</button>
              <button class="btn btn-sm btn-outline-danger action-btn" data-delete-loan-id="${loan.id}">Delete</button>
            </div>
          </td>`;
        activeBody.appendChild(row);
      });

      returnedLoans.forEach(loan => {
        const row = document.createElement('tr');
        row.innerHTML = `
          <td>${loan.user_name || loan.user_id}</td>
          <td>${loan.book_title || loan.book_id}</td>
          <td>${formatDate(loan.returned_at)}</td>
          <td>
            <button class="btn btn-sm btn-outline-danger action-btn" data-delete-loan-id="${loan.id}">Delete</button>
          </td>`;
        returnedBody.appendChild(row);
      });

      if (activeLoans.length === 0) {
        activeBody.innerHTML = `<tr><td colspan="5" class="text-center text-muted">Belum ada buku yang dipinjam</td></tr>`;
      }
      if (returnedLoans.length === 0) {
        returnedBody.innerHTML = `<tr><td colspan="4" class="text-center text-muted">Belum ada buku yang dikembalikan</td></tr>`;
      }

      activeBody.querySelectorAll('[data-return-id]').forEach(button => {
        button.addEventListener('click', async () => {
          try {
            await api(`/api/loans/${button.dataset.returnId}/return`, { method: 'POST' });
            showToast('Buku berhasil dikembalikan');
            await refreshAll();
          } catch (error) {
            showToast(error.message, 'danger');
          }
        });
      });
    }

    function renderEvents() {
      const body = document.getElementById('eventTableBody');
      const query = document.getElementById('eventSearch').value.trim().toLowerCase();
      const filtered = state.events.filter(event => {
        const haystack = `${event.event_type || ''} ${event.title || ''} ${event.book_id || ''} ${event.user_id || ''}`.toLowerCase();
        return haystack.includes(query);
      });

      body.innerHTML = '';
      filtered.forEach(event => {
        const row = document.createElement('tr');
        row.innerHTML = `
          <td>${formatDate(event.created_at)}</td>
          <td>${event.event_type || 'book.new'}</td>
          <td>${event.book_id || '-'}</td>
          <td>${event.title || '-'}</td>
          <td>${event.user_id || '-'}</td>`;
        body.appendChild(row);
      });
      if (filtered.length === 0) {
        body.innerHTML = `<tr><td colspan="5" class="text-center text-muted">Tidak ada event yang cocok</td></tr>`;
      }
    }

    function updateCounts() {
      document.getElementById('usersCount').textContent = String(state.users.length);
      document.getElementById('booksCount').textContent = String(state.books.length);
      document.getElementById('borrowedCount').textContent = String(state.loans.filter(item => item.status !== 'returned').length);
      document.getElementById('returnedCount').textContent = String(state.loans.filter(item => item.status === 'returned').length);
      document.getElementById('eventsCount').textContent = String(state.events.length);
    }

    function updateDemoButtons(demoState = {}) {
      const bookDown = Boolean(demoState.book_service?.down);
      const userDown = Boolean(demoState.user_service?.down);

      const bookButton = document.getElementById('demoBookServiceBtn');
      const userButton = document.getElementById('demoUserServiceBtn');

      bookButton.textContent = bookDown ? 'Restore Book Service' : 'Simulate Book Service Down';
      bookButton.className = `btn ${bookDown ? 'btn-success' : 'btn-outline-danger'}`;

      userButton.textContent = userDown ? 'Restore User Service' : 'Simulate User Service Down';
      userButton.className = `btn ${userDown ? 'btn-success' : 'btn-outline-warning'}`;
    }

    async function loadStatuses() {
      try {
        const data = await api('/api/status');
        state.statuses = data;
        setStatus('gateway', data.gateway?.status === 'ok');
        setStatus('user', data.user_service?.status === 'ok');
        setStatus('book', data.book_service?.status === 'ok');
        setStatus('loan', data.loan_service?.status === 'ok');
        updateDemoButtons(data.demo || {});
      } catch (error) {
        setStatus('gateway', false);
        setStatus('user', false);
        setStatus('book', false);
        setStatus('loan', false);
        updateDemoButtons({
          book_service: { down: false },
          user_service: { down: false }
        });
      }
    }

    async function toggleDemoService(service) {
      try {
        const currentState = state.statuses?.demo || {};
        const isDown = Boolean(currentState[`${service}_service`]?.down);
        const action = isDown ? 'up' : 'down';

        await api(`/api/demo/${service}-service/${action}`, { method: 'POST' });
        await refreshAll();
        showToast(`${service === 'book' ? 'Book Service' : 'User Service'} demo ${isDown ? 'dipulihkan' : 'diaktifkan'}`);
      } catch (error) {
        showToast(error.message, 'danger');
      }
    }

    async function loadUsers() {
      try {
        state.users = await api('/api/users');
      } catch (error) {
        state.users = [];
      }
      renderUsers();
      renderLoanSelectors();
    }

    async function loadBooks() {
      try {
        state.books = await api('/api/books');
      } catch (error) {
        state.books = [];
      }
      renderBooks();
      renderLoanSelectors();
    }

    async function loadLoans() {
      try {
        state.loans = await api('/api/loans');
      } catch (error) {
        state.loans = [];
      }
      renderLoans();
      updateCounts();
    }

    async function loadEvents() {
      try {
        state.events = await api('/api/events');
      } catch (error) {
        state.events = [];
      }
      renderEvents();
      updateCounts();
    }

    async function loadRabbitMQMetrics() {
      try {
        state.rabbitmq = await api('/api/rabbitmq/queue-ops');
      } catch (error) {
        state.rabbitmq = {
          status: 'down',
          queue: {
            name: 'book_events',
            messages: 0,
            ready: 0,
            unacked: 0,
            consumers: 0
          },
          stats: {
            publish: 0,
            deliver_get: 0,
            ack: 0,
            redeliver: 0
          },
          history: []
        };
      }
      renderRabbitMQMetrics();
    }

    async function refreshAll() {
      await Promise.allSettled([loadStatuses(), loadUsers(), loadBooks(), loadLoans(), loadEvents(), loadRabbitMQMetrics()]);
    }

    setInterval(() => {
      loadRabbitMQMetrics();
    }, 5000);

    async function deleteUser(id) {
      try {
        await api(`/api/users/${id}`, { method: 'DELETE' });
        showToast('User berhasil dihapus');
        await refreshAll();
      } catch (error) {
        showToast(error.message, 'danger');
      }
    }

    async function deleteBook(id) {
      try {
        await api(`/api/books/${id}`, { method: 'DELETE' });
        showToast('Buku berhasil dihapus');
        await refreshAll();
      } catch (error) {
        showToast(error.message, 'danger');
      }
    }

    async function deleteLoan(id) {
      try {
        await api(`/api/loans/${id}`, { method: 'DELETE' });
        showToast('Peminjaman berhasil dihapus');
        await refreshAll();
      } catch (error) {
        showToast(error.message, 'danger');
      }
    }

    document.getElementById('refreshBtn').addEventListener('click', refreshAll);
    document.getElementById('refreshEventsBtn').addEventListener('click', loadEvents);
    document.getElementById('demoBookServiceBtn').addEventListener('click', () => toggleDemoService('book'));
    document.getElementById('demoUserServiceBtn').addEventListener('click', () => toggleDemoService('user'));
    document.getElementById('bookSearch').addEventListener('input', renderBooks);
    document.getElementById('eventSearch').addEventListener('input', renderEvents);

    document.addEventListener('click', async (event) => {
      const userButton = event.target.closest('[data-delete-user-id]');
      const bookButton = event.target.closest('[data-delete-book-id]');
      const loanButton = event.target.closest('[data-delete-loan-id]');

      if (userButton) {
        if (!confirm('Hapus user ini?')) return;
        await deleteUser(userButton.dataset.deleteUserId);
        return;
      }

      if (bookButton) {
        if (!confirm('Hapus buku ini?')) return;
        await deleteBook(bookButton.dataset.deleteBookId);
        return;
      }

      if (loanButton) {
        if (!confirm('Hapus peminjaman ini?')) return;
        await deleteLoan(loanButton.dataset.deleteLoanId);
      }
    });

    document.getElementById('userForm').addEventListener('submit', async (event) => {
      event.preventDefault();
      try {
        await api('/api/users', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: document.getElementById('userName').value.trim(), email: document.getElementById('userEmail').value.trim() }) });
        showToast('User created');
        event.target.reset();
        await loadUsers();
      } catch (error) {
        showToast(error.message, 'danger');
      }
    });

    document.getElementById('bookForm').addEventListener('submit', async (event) => {
      event.preventDefault();
      try {
        await api('/api/books', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            title: document.getElementById('bookTitle').value.trim(),
            author: document.getElementById('bookAuthor').value.trim(),
            year: document.getElementById('bookYear').value ? Number(document.getElementById('bookYear').value) : null,
            user_id: document.getElementById('bookUser').value
          })
        });
        showToast('book created');
        event.target.reset();
        await loadBooks();
        await loadEvents();
      } catch (error) {
        showToast(error.message, 'danger');
      }
    });

    document.getElementById('loanForm').addEventListener('submit', async (event) => {
      event.preventDefault();
      try {
        await api('/api/loans', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            user_id: document.getElementById('loanUser').value,
            book_id: document.getElementById('loanBook').value,
            due_date: document.getElementById('loanDueDate').value
          })
        });
        showToast('buku telah terpinjam');
        event.target.reset();
        await loadLoans();
      } catch (error) {
        showToast(error.message, 'danger');
      }
    });

    refreshAll();
  </script>
</body>
</html>
        """
    )


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/api/demo/book-service/down")
def demo_book_service_down():
    return simulate_service_down("book", True)


@app.post("/api/demo/book-service/up")
def demo_book_service_up():
    return simulate_service_down("book", False)


@app.post("/api/demo/user-service/down")
def demo_user_service_down():
    return simulate_service_down("user", True)


@app.post("/api/demo/user-service/up")
def demo_user_service_up():
    return simulate_service_down("user", False)


@app.get("/api/status")
def status():
    return {
        "gateway": {"status": "ok"},
        "user_service": {
            "status": "ok" if (not is_simulated_down("user") and request_health(f"{USER_SERVICE_URL}/health")) else "down"
        },
        "book_service": {
            "status": "ok" if (not is_simulated_down("book") and request_health(f"{BOOK_SERVICE_URL}/health")) else "down"
        },
        "loan_service": {"status": "ok"},
        "demo": {
            "book_service": {"down": is_simulated_down("book")},
            "user_service": {"down": is_simulated_down("user")},
        },
    }


@app.get("/api/rabbitmq/queue-ops")
def rabbitmq_queue_ops():
    try:
        overview_response = requests.get(
            rabbitmq_management_url("/api/overview"),
            auth=(RABBITMQ_USER, RABBITMQ_PASS),
            timeout=5,
        )
        queue_response = requests.get(
            rabbitmq_management_url(f"/api/queues/%2f/{RABBITMQ_QUEUE}"),
            auth=(RABBITMQ_USER, RABBITMQ_PASS),
            timeout=5,
        )
        overview_response.raise_for_status()
        queue_response.raise_for_status()

        overview_data = overview_response.json()
        queue_data = queue_response.json()
        message_stats = overview_data.get("message_stats") or {}

        raw_stats = {
            "publish": safe_number(message_stats.get("publish")),
            "deliver_get": safe_number(message_stats.get("deliver_get")),
            "ack": safe_number(message_stats.get("ack")),
            "redeliver": safe_number(message_stats.get("redeliver")),
        }
        current_stats = append_rabbitmq_history(raw_stats, datetime.utcnow())

        return {
            "status": "ok",
            "queue": {
                "name": queue_data.get("name", RABBITMQ_QUEUE),
                "messages": safe_number(queue_data.get("messages")),
                "ready": safe_number(queue_data.get("messages_ready")),
                "unacked": safe_number(queue_data.get("messages_unacknowledged")),
                "consumers": safe_number(queue_data.get("consumers")),
            },
            "stats": current_stats,
            "history": RABBITMQ_HISTORY,
        }
    except requests.RequestException:
        return {
            "status": "down",
            "queue": {
                "name": RABBITMQ_QUEUE,
                "messages": 0,
                "ready": 0,
                "unacked": 0,
                "consumers": 0,
            },
            "stats": {
                "publish": 0,
                "deliver_get": 0,
                "ack": 0,
                "redeliver": 0,
            },
            "history": RABBITMQ_HISTORY,
        }


@app.get("/api/users")
def get_users():
    if is_simulated_down("user"):
        return []

    try:
        return get_json(f"{USER_SERVICE_URL}/api/users")
    except requests.RequestException:
        return []


@app.post("/api/users")
def create_user(payload: UserCreate):
    if is_simulated_down("user"):
        raise HTTPException(status_code=503, detail="User Service sedang down / tidak bisa diakses")

    try:
        return post_json(f"{USER_SERVICE_URL}/api/users", payload.model_dump())
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail="User Service sedang down / tidak bisa diakses") from exc


@app.delete("/api/users/{user_id}")
def delete_user(user_id: str):
    if is_simulated_down("user"):
        raise HTTPException(status_code=503, detail="User Service sedang down / tidak bisa diakses")

    try:
        return delete_json(f"{USER_SERVICE_URL}/api/users/{user_id}")
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail="User Service sedang down / tidak bisa diakses") from exc


@app.get("/api/books")
def get_books():
    if is_simulated_down("book"):
        return []

    try:
        return get_json(f"{BOOK_SERVICE_URL}/api/books")
    except requests.RequestException:
        return []


@app.post("/api/books")
def create_book(payload: BookCreate):
    if is_simulated_down("book"):
        raise HTTPException(status_code=503, detail=book_service_unavailable_message())

    try:
        created_book = post_json(f"{BOOK_SERVICE_URL}/api/books", payload.model_dump(exclude_none=True))
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail=book_service_unavailable_message()) from exc

    event = {
        "event_type": "book.new",
        "book_id": created_book.get("id"),
        "title": created_book.get("title"),
        "user_id": payload.user_id,
        "created_at": now_iso(),
    }
    event_collection.insert_one(event)
    return created_book


@app.delete("/api/books/{book_id}")
def delete_book(book_id: str):
    if is_simulated_down("book"):
        raise HTTPException(status_code=503, detail=book_service_unavailable_message())

    try:
        return delete_json(f"{BOOK_SERVICE_URL}/api/books/{book_id}")
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail=book_service_unavailable_message()) from exc


@app.get("/api/loans")
def get_loans():
    loans = [serialize_doc(loan) for loan in loan_collection.find({}, sort=[("_id", -1)])]
    return loans


@app.post("/api/loans")
def create_loan(payload: LoanRequest):
    if is_simulated_down("user"):
        raise HTTPException(status_code=503, detail="User Service sedang down / tidak bisa diakses")
    if is_simulated_down("book"):
        raise HTTPException(status_code=503, detail=book_service_unavailable_message())

    users = get_json(f"{USER_SERVICE_URL}/api/users")
    books = get_json(f"{BOOK_SERVICE_URL}/api/books")

    user_exists = any(user.get("id") == payload.user_id for user in users)
    book_exists = any(book.get("id") == payload.book_id for book in books)

    if not user_exists:
        raise HTTPException(status_code=404, detail="User tidak ditemukan")
    if not book_exists:
        raise HTTPException(status_code=404, detail="Buku tidak ditemukan")

    active_loan = loan_collection.find_one({"book_id": payload.book_id, "status": {"$ne": "returned"}})
    if active_loan:
        raise HTTPException(status_code=409, detail="Buku sedang dipinjam")

    user = next(user for user in users if user.get("id") == payload.user_id)
    book = next(book for book in books if book.get("id") == payload.book_id)

    loan_doc = {
        "user_id": payload.user_id,
        "user_name": user.get("name") or user.get("username"),
        "book_id": payload.book_id,
        "book_title": book.get("title"),
        "due_date": payload.due_date,
        "status": "borrowed",
        "borrowed_at": now_iso(),
        "returned_at": None,
    }
    result = loan_collection.insert_one(loan_doc)
    loan_id = str(result.inserted_id)

    publish_event(
        "loan.borrowed",
        {
            "loan_id": loan_id,
            "user_id": payload.user_id,
            "book_id": payload.book_id,
            "book_title": book.get("title"),
            "due_date": payload.due_date,
            "status": "borrowed",
        },
    )

    return serialize_doc({"_id": result.inserted_id, **loan_doc})


@app.post("/api/loans/{loan_id}/return")
def return_loan(loan_id: str):
    loan = loan_collection.find_one({"_id": ObjectId(loan_id)})
    if loan is None:
        raise HTTPException(status_code=404, detail="Peminjaman tidak ditemukan")

    loan_collection.update_one(
        {"_id": ObjectId(loan_id)},
        {"$set": {"status": "returned", "returned_at": now_iso()}},
    )

    publish_event(
        "loan.returned",
        {
            "loan_id": loan_id,
            "user_id": loan.get("user_id"),
            "book_id": loan.get("book_id"),
            "status": "returned",
        },
    )

    return {"id": loan_id, "status": "returned"}


@app.delete("/api/loans/{loan_id}")
def delete_loan(loan_id: str):
    loan = loan_collection.find_one({"_id": ObjectId(loan_id)})
    if loan is None:
        raise HTTPException(status_code=404, detail="Peminjaman tidak ditemukan")

    result = loan_collection.delete_one({"_id": ObjectId(loan_id)})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail="Peminjaman tidak ditemukan")

    publish_event(
        "loan.deleted",
        {
            "loan_id": loan_id,
            "user_id": loan.get("user_id"),
            "book_id": loan.get("book_id"),
            "status": "deleted",
        },
    )

    return {"id": loan_id, "deleted": True}


@app.get("/api/events")
def get_events():
    return [serialize_doc(event) for event in event_collection.find({}, sort=[("_id", -1)])]
