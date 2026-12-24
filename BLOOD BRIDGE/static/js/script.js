/**
 * BloodBridge — Shared Frontend Utilities & API Client
 * Communicates strictly with Flask REST APIs (no AWS credentials or SDK calls in browser).
 */
window.BB = (() => {
  function esc(value) {
    if (value === null || value === undefined) return "";
    return String(value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  async function api(url, options = {}) {
    const cfg = {
      credentials: "same-origin",
      headers: {
        "Content-Type": "application/json",
        ...(options.headers || {}),
      },
      ...options,
    };
    if (cfg.body && typeof cfg.body === "object" && !(cfg.body instanceof FormData)) {
      cfg.body = JSON.stringify(cfg.body);
    }
    const resp = await fetch(url, cfg);
    const contentType = resp.headers.get("content-type") || "";
    const data = contentType.includes("application/json")
      ? await resp.json()
      : { message: await resp.text() };

    if (!resp.ok) {
      const errMsg = (data && data.error) || `Request failed (${resp.status})`;
      const err = new Error(errMsg);
      err.status = resp.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  function toast(message, type = "info") {
    let container = document.getElementById("toastContainer");
    if (!container) {
      container = document.createElement("div");
      container.id = "toastContainer";
      container.className = "toast-container";
      document.body.appendChild(container);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.setAttribute("role", "status");
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 0.25s ease";
      setTimeout(() => el.remove(), 260);
    }, 3800);
  }

  function openModal(id) {
    const el = document.getElementById(id);
    if (!el) return;
    el.classList.add("open");
    document.body.style.overflow = "hidden";
  }

  function closeModal(id) {
    const el = document.getElementById(id);
    if (!el) return;
    el.classList.remove("open");
    document.body.style.overflow = "";
  }

  function formatDate(iso) {
    if (!iso) return "—";
    const s = String(iso).slice(0, 10);
    const parts = s.split("-");
    if (parts.length !== 3) return esc(s);
    const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    const m = parseInt(parts[1], 10) - 1;
    return `${months[m] || parts[1]} ${parseInt(parts[2], 10)}, ${parts[0]}`;
  }

  function formatDateTime(iso) {
    if (!iso) return "—";
    try {
      const dt = new Date(iso);
      return dt.toLocaleString(undefined, {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      });
    } catch {
      return esc(iso);
    }
  }

  function statusBadge(status) {
    const st = String(status || "").toLowerCase();
    const map = {
      available: "badge-teal",
      healthy: "badge-teal",
      fulfilled: "badge-teal",
      published: "badge-teal",
      dispatched: "badge-blue",
      approved: "badge-blue",
      matching: "badge-blue",
      reserved: "badge-amber",
      pending: "badge-amber",
      cooldown: "badge-amber",
      simulated: "badge-amber",
      low_stock: "badge-amber",
      critical: "badge-red",
      urgent: "badge-amber",
      standard: "badge-slate",
      expired: "badge-red",
      rejected: "badge-red",
      failed: "badge-red",
      cancelled: "badge-slate",
      unavailable: "badge-slate",
    };
    const cls = map[st] || "badge-slate";
    return `<span class="badge ${cls}">${esc(st.replace(/_/g, " "))}</span>`;
  }

  function urgencyBadge(urgency) {
    const u = String(urgency || "").toLowerCase();
    const cls = u === "critical" ? "badge-red" : u === "urgent" ? "badge-amber" : "badge-slate";
    return `<span class="badge ${cls}">${esc(u)}</span>`;
  }

  function bloodChip(bg) {
    return `<span class="blood-chip">${esc(bg)}</span>`;
  }

  function renderStockMatrix(containerId, matrix) {
    const el = document.getElementById(containerId);
    if (!el || !Array.isArray(matrix)) return;
    const maxUnits = Math.max(12, ...matrix.map((m) => m.available_units || 0));
    el.innerHTML = matrix
      .map((item) => {
        const pct = Math.min(100, Math.round(((item.available_units || 0) / maxUnits) * 100));
        const tileCls = item.available_units <= 2 ? "critical" : item.low_stock ? "low" : "";
        const fillCls = item.available_units <= 2 ? "critical" : item.low_stock ? "low" : "";
        const pillCls =
          item.available_units <= 2 ? "badge-red" : item.low_stock ? "badge-amber" : "badge-teal";
        return `
          <div class="stock-tile ${tileCls}">
            <div class="stock-tile-head">
              <span class="stock-group-name">${esc(item.blood_group)}</span>
              <span class="badge ${pillCls}">${esc(item.status_label)}</span>
            </div>
            <div class="stock-count">${item.available_units} <span>units</span></div>
            <div class="stock-bar-track">
              <div class="stock-bar-fill ${fillCls}" style="width: ${Math.max(4, pct)}%"></div>
            </div>
            <div class="stock-meta">
              <span>${item.reserved_units} reserved</span>
              <span>${item.expiring_soon_units > 0 ? `${item.expiring_soon_units} exp. soon` : "Fresh"}</span>
            </div>
          </div>`;
      })
      .join("");
  }

  async function logout() {
    try {
      await api("/api/auth/logout", { method: "POST" });
    } catch {
      // ignore
    }
    window.location.href = "/";
  }

  // Global event listeners for modal close and mobile sidebar
  document.addEventListener("DOMContentLoaded", () => {
    document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
      backdrop.addEventListener("click", (ev) => {
        if (ev.target === backdrop) closeModal(backdrop.id);
      });
    });

    document.addEventListener("keydown", (ev) => {
      if (ev.key === "Escape") {
        document.querySelectorAll(".modal-backdrop.open").forEach((m) => closeModal(m.id));
      }
    });

    const menuBtn = document.getElementById("mobileMenuBtn");
    const sidebar = document.getElementById("appSidebar");
    const backdrop = document.getElementById("sidebarBackdrop");
    if (menuBtn && sidebar && backdrop) {
      menuBtn.addEventListener("click", () => {
        sidebar.classList.toggle("open");
        backdrop.classList.toggle("open");
      });
      backdrop.addEventListener("click", () => {
        sidebar.classList.remove("open");
        backdrop.classList.remove("open");
      });
    }
  });

  return {
    esc,
    api,
    toast,
    openModal,
    closeModal,
    formatDate,
    formatDateTime,
    statusBadge,
    urgencyBadge,
    bloodChip,
    renderStockMatrix,
    logout,
  };
})();
