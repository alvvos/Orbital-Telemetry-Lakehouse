(function () {
  "use strict";

  const PHASE_LABELS = {
    ORBITING: "En órbita",
    SUB_ORBITAL: "Suborbital",
    FLYING: "En ascenso",
    PRE_LAUNCH: "En plataforma",
    LANDED: "Aterrizado",
    SPLASHED: "Amerizado",
    ESCAPING: "Trayectoria de escape"
  };

  const SEVERITY_LABELS = {
    ANOMALY: "Anomalía",
    WARNING: "Aviso",
    NOMINAL: "Nominal"
  };

  function formatPhase(raw) {
    if (!raw) {
      return "Activo";
    }
    const key = String(raw).trim().toUpperCase();
    return PHASE_LABELS[key] || String(raw).replace(/_/g, " ");
  }

  function formatSeverity(raw) {
    if (!raw) {
      return "Nominal";
    }
    const key = String(raw).trim().toUpperCase();
    return SEVERITY_LABELS[key] || String(raw);
  }

  function readJsonScript(id, fallback) {
    const el = document.getElementById(id);
    if (!el || !el.textContent) {
      return fallback;
    }
    try {
      return JSON.parse(el.textContent);
    } catch (_err) {
      return fallback;
    }
  }

  function setText(id, text) {
    const el = document.getElementById(id);
    if (el) {
      el.textContent = text;
    }
  }

  function updateHud(point, assessment) {
    if (!point) {
      return;
    }
    setText("hud-met", `${Number(point.mission_time).toFixed(1)} s`);
    setText("hud-alt", `${(Number(point.altitude_asl) / 1000.0).toFixed(2)} km`);
    setText("hud-vel", `${Number(point.orbital_speed).toFixed(1)} m/s`);
    setText(
      "hud-apsides",
      `${(Number(point.apoapsis) / 1000.0).toFixed(1)} / ${(Number(point.periapsis) / 1000.0).toFixed(1)} km`
    );
    setText(
      "hud-q-mach",
      `${(Number(point.dynamic_pressure) / 1000.0).toFixed(2)} kPa · M${Number(point.mach).toFixed(2)}`
    );
    setText(
      "hud-g-twr",
      `${Number(point.g_force).toFixed(2)} G · ${Number(point.twr).toFixed(2)}`
    );
    setText("hud-thermal", Number(point.thermal_stress_index).toFixed(4));
    setText(
      "hud-fuel-dv",
      `${Number(point.liquid_fuel_pct).toFixed(1)}% · ${Number(point.stage_delta_v).toFixed(0)} m/s`
    );
    setText("hud-energy", `${(Number(point.specific_orbital_energy) / 1e6).toFixed(3)} MJ/kg`);
    setText(
      "hud-attitude",
      `${Number(point.pitch).toFixed(1)}° / ${Number(point.heading).toFixed(1)}° / ${Number(point.roll).toFixed(1)}°`
    );
    setText("hud-stage", `Etapa ${point.stage}`);

    const phaseBadge = document.getElementById("live-phase-badge");
    if (phaseBadge) {
      phaseBadge.textContent = formatPhase(point.vessel_status);
      phaseBadge.className =
        point.vessel_status === "ORBITING" ? "badge badge-success" : "badge badge-info";
    }

    if (assessment) {
      setText("hud-anomaly-score", Number(assessment.score).toFixed(5));
      setText("hud-model-source", `Fuente: ${assessment.model_source}`);
      const badge = document.getElementById("hud-anomaly-badge");
      if (badge) {
        badge.textContent = formatSeverity(assessment.severity);
        if (assessment.severity === "ANOMALY") {
          badge.className = "badge badge-danger";
        } else if (assessment.severity === "WARNING") {
          badge.className = "badge badge-warning";
        } else {
          badge.className = "badge badge-success";
        }
      }
      const reasons = Array.isArray(assessment.reasons) ? assessment.reasons : [];
      setText("hud-anomaly-reasons", reasons.length > 0 ? reasons.join(" · ") : "Sin desviaciones físicas.");
    }
  }

  document.addEventListener("DOMContentLoaded", function () {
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

    const initialTrail = readJsonScript("initial-trail-data", []);
    const initialLatest = readJsonScript("initial-latest-data", null);
    const initialAssessment = readJsonScript("initial-assessment-data", null);

    if (initialTrail.length > 0) {
      scene3d.setTrail(initialTrail);
      envelope3d.setPoints(initialTrail);
      if (isolationPlot) {
        isolationPlot.setPoints(initialTrail);
      }
    } else if (isolationPlot) {
      isolationPlot.setPoints([]);
    }
    if (initialLatest) {
      updateHud(initialLatest, initialAssessment);
    }

    const wsBadge = document.getElementById("ws-status-badge");
    const kafkaBadge = document.getElementById("kafka-status-badge");

    function connectWebSocket() {
      const protocol = window.location.protocol === "https:" ? "wss" : "ws";
      const socket = new WebSocket(`${protocol}://${window.location.host}/ws/telemetry`);

      socket.onopen = function () {
        if (wsBadge) {
          wsBadge.textContent = "WebSocket en vivo";
          wsBadge.className = "badge badge-success";
        }
      };

      socket.onmessage = function (event) {
        let msg;
        try {
          msg = JSON.parse(event.data);
        } catch (_err) {
          return;
        }

        if (kafkaBadge && typeof msg.kafka_connected === "boolean") {
          kafkaBadge.className = msg.kafka_connected ? "badge badge-success" : "badge badge-warning";
          if (msg.kafka_status_message) {
            kafkaBadge.textContent = msg.kafka_status_message;
          }
        }

        if (msg.type === "init") {
          if (Array.isArray(msg.trail) && msg.trail.length > 0) {
            scene3d.setTrail(msg.trail);
            envelope3d.setPoints(msg.trail);
            if (isolationPlot) {
              isolationPlot.setPoints(msg.trail);
            }
          }
          if (msg.point) {
            updateHud(msg.point, msg.assessment);
          }
        } else if (msg.type === "telemetry" && msg.point) {
          scene3d.updatePoint(msg.point, true);
          envelope3d.appendPoint(msg.point);
          if (isolationPlot) {
            isolationPlot.appendPoint(msg.point);
          }
          updateHud(msg.point, msg.assessment);
        }
      };

      socket.onclose = function () {
        if (wsBadge) {
          wsBadge.textContent = "Reconectando WebSocket…";
          wsBadge.className = "badge badge-warning";
        }
        window.setTimeout(connectWebSocket, 2000);
      };
    }

    connectWebSocket();
  });
})();
