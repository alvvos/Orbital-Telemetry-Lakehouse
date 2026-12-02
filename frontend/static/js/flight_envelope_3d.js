(function (global) {
  "use strict";

  const COLOR_LABELS = {
    thermal_stress_index: "Estrés térmico",
    dynamic_pressure: "Presión dinámica Q (Pa)",
    g_force: "Carga estructural (G)",
    anomaly_score: "Puntuación de anomalía"
  };

  class FlightEnvelope3D {
    constructor(containerId, colorSelectId) {
      this.container = document.getElementById(containerId);
      this.colorSelect = document.getElementById(colorSelectId);
      this.points = [];
      this.colorField = this.colorSelect ? this.colorSelect.value : "thermal_stress_index";
      this.lastRenderMs = 0;

      if (this.colorSelect) {
        this.colorSelect.addEventListener("change", () => {
          this.colorField = this.colorSelect.value;
          this.render(true);
        });
      }
    }

    setPoints(points) {
      this.points = Array.isArray(points) ? points.slice(-600) : [];
      this.render(true);
    }

    appendPoint(point) {
      if (!point) {
        return;
      }
      this.points.push(point);
      if (this.points.length > 600) {
        this.points.shift();
      }
      this.render(false);
    }

    render(force, cursorIndex = -1) {
      if (!this.container) {
        return;
      }
      if (typeof Plotly === "undefined") {
        this.container.innerHTML =
          '<div style="padding:1.5rem;color:#687282;">Plotly 3D no disponible sin conexión CDN.</div>';
        return;
      }

      const now = Date.now();
      if (!force && now - this.lastRenderMs < 550) {
        return;
      }
      this.lastRenderMs = now;

      const x = [];
      const y = [];
      const z = [];
      const colorValues = [];
      const ax = [];
      const ay = [];
      const az = [];

      this.points.forEach((pt) => {
        const met = Number(pt.mission_time) || 0;
        const speed = Number(pt.orbital_speed) || 0;
        const altKm = (Number(pt.altitude_asl) || 0) / 1000.0;
        x.push(met);
        y.push(speed);
        z.push(altKm);
        colorValues.push(Number(pt[this.colorField]) || 0);
        if (pt.is_anomaly) {
          ax.push(met);
          ay.push(speed);
          az.push(altKm);
        }
      });

      const traces = [
        {
          type: "scatter3d",
          mode: "lines+markers",
          name: "Trayectoria física",
          x: x,
          y: y,
          z: z,
          marker: {
            size: 3,
            color: colorValues,
            colorscale: this.colorField === "anomaly_score" ? "RdBu" : "Viridis",
            colorbar: {
              title: COLOR_LABELS[this.colorField] || this.colorField,
              tickfont: { color: "#4a5362", size: 10 },
              titlefont: { color: "#151921", size: 11 }
            }
          },
          line: {
            width: 4,
            color: colorValues,
            colorscale: this.colorField === "anomaly_score" ? "RdBu" : "Viridis"
          }
        }
      ];

      if (ax.length > 0) {
        traces.push({
          type: "scatter3d",
          mode: "markers",
          name: "Anomalía detectada",
          x: ax,
          y: ay,
          z: az,
          marker: {
            size: 6,
            color: "#c93030",
            symbol: "diamond"
          }
        });
      }

      if (cursorIndex >= 0 && cursorIndex < this.points.length) {
        const cur = this.points[cursorIndex];
        traces.push({
          type: "scatter3d",
          mode: "markers",
          name: "Instante actual",
          x: [Number(cur.mission_time) || 0],
          y: [Number(cur.orbital_speed) || 0],
          z: [(Number(cur.altitude_asl) || 0) / 1000.0],
          marker: { size: 7, color: "#1b4fd8", line: { color: "#ffffff", width: 2 } }
        });
      }

      const layout = {
        paper_bgcolor: "#ffffff",
        plot_bgcolor: "#ffffff",
        font: { color: "#151921", size: 11, family: "IBM Plex Sans, Segoe UI, sans-serif" },
        margin: { l: 0, r: 0, b: 0, t: 10 },
        showlegend: true,
        legend: {
          x: 0.01,
          y: 0.99,
          bgcolor: "rgba(255,255,255,0.9)",
          bordercolor: "#d7dce3",
          borderwidth: 1
        },
        scene: {
          xaxis: { title: "MET (s)", gridcolor: "#dde2ea", zerolinecolor: "#adb6c4", backgroundcolor: "#fafbfc", showbackground: true },
          yaxis: { title: "Vel. orbital (m/s)", gridcolor: "#dde2ea", zerolinecolor: "#adb6c4", backgroundcolor: "#fafbfc", showbackground: true },
          zaxis: { title: "Altitud ASL (km)", gridcolor: "#dde2ea", zerolinecolor: "#adb6c4", backgroundcolor: "#fafbfc", showbackground: true },
          bgcolor: "#ffffff"
        }
      };

      Plotly.react(this.container, traces, layout, {
        responsive: true,
        displaylogo: false
      });
    }
  }

  global.FlightEnvelope3D = FlightEnvelope3D;
})(window);
