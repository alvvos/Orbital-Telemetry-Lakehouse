(function () {
  "use strict";

  document.addEventListener("DOMContentLoaded", function () {
    const dataEl = document.getElementById("history-trajectory-data");
    let points = [];
    if (dataEl && dataEl.textContent) {
      try {
        points = JSON.parse(dataEl.textContent);
      } catch (_err) {
        points = [];
      }
    }

    const scene3d = new window.OrbitalScene3D("orbital-viewport-3d", "orbital-hud-overlay");
    const envelope3d = new window.FlightEnvelope3D("flight-envelope-3d", "envelope-color-select");
    const isolationPlot = window.IsolationCutsPlot
      ? new window.IsolationCutsPlot(
          "isolation-cuts-plot",
          "isolation-projection-select",
          "isolation-tree-select",
          "isolation-cuts-summary"
        )
      : null;

    const scrubber = document.getElementById("replay-scrubber");
    const counter = document.getElementById("replay-counter");
    const playBtn = document.getElementById("replay-play-btn");
    const pauseBtn = document.getElementById("replay-pause-btn");
    const speedSelect = document.getElementById("replay-speed-select");
    const statusBadge = document.getElementById("replay-status-badge");

    const PHASE_LABELS = {
      ORBITING: "En órbita",
      SUB_ORBITAL: "Suborbital",
      FLYING: "En ascenso",
      PRE_LAUNCH: "En plataforma",
      LANDED: "Aterrizado",
      SPLASHED: "Amerizado",
      ESCAPING: "Trayectoria de escape"
    };

    function formatPhase(raw) {
      if (!raw) {
        return "Activo";
      }
      const key = String(raw).trim().toUpperCase();
      return PHASE_LABELS[key] || String(raw).replace(/_/g, " ");
    }

    if (!points.length) {
      if (statusBadge) {
        statusBadge.textContent = "Sin muestras 3D";
        statusBadge.className = "badge badge-muted";
      }
      if (isolationPlot) {
        isolationPlot.setPoints([]);
      }
      return;
    }

    scene3d.setTrail(points);
    envelope3d.setPoints(points);
    if (isolationPlot) {
      isolationPlot.setPoints(points);
    }

    let index = points.length - 1;
    let timer = null;

    if (scrubber) {
      scrubber.max = String(points.length - 1);
      scrubber.value = String(index);
    }

    function renderAt(targetIndex) {
      index = Math.max(0, Math.min(points.length - 1, targetIndex));
      const pt = points[index];
      scene3d.updatePoint(pt, false);
      envelope3d.render(true, index);
      if (isolationPlot) {
        isolationPlot.render(true, index);
      }
      if (scrubber) {
        scrubber.value = String(index);
      }
      if (counter) {
        counter.textContent = `${index + 1} / ${points.length} (MET ${Number(pt.mission_time).toFixed(1)} s)`;
      }
      if (statusBadge) {
        statusBadge.textContent = pt.is_anomaly ? "Anomalía" : formatPhase(pt.vessel_status);
        statusBadge.className = pt.is_anomaly ? "badge badge-danger" : "badge badge-info";
      }
    }

    function stopTimer() {
      if (timer !== null) {
        window.clearInterval(timer);
        timer = null;
      }
    }

    function startTimer() {
      stopTimer();
      if (index >= points.length - 1) {
        index = 0;
      }
      const speed = Number(speedSelect ? speedSelect.value : 2) || 2;
      const stepMs = Math.max(40, Math.floor(240 / speed));
      timer = window.setInterval(function () {
        if (index >= points.length - 1) {
          stopTimer();
          return;
        }
        renderAt(index + 1);
      }, stepMs);
    }

    if (playBtn) {
      playBtn.addEventListener("click", startTimer);
    }
    if (pauseBtn) {
      pauseBtn.addEventListener("click", stopTimer);
    }
    if (speedSelect) {
      speedSelect.addEventListener("change", function () {
        if (timer !== null) {
          startTimer();
        }
      });
    }
    if (scrubber) {
      scrubber.addEventListener("input", function () {
        stopTimer();
        renderAt(Number(scrubber.value) || 0);
      });
    }

    renderAt(points.length - 1);
  });
})();
