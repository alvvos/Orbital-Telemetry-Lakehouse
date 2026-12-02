(function (global) {
  "use strict";

  const FEATURE_SPECS = [
    { key: "thermal_stress_index", label: "Estrés térmico", scale: 1.0 },
    { key: "g_force", label: "Carga estructural (G)", scale: 1.0 },
    { key: "dynamic_pressure", label: "Presión dinámica Q (kPa)", scale: 1e-3 },
    { key: "angle_of_attack", label: "Ángulo de ataque (°)", scale: 1.0 },
    { key: "vertical_acceleration", label: "Aceleración vertical (m/s²)", scale: 1.0 },
    { key: "orbital_speed", label: "Velocidad orbital (m/s)", scale: 1.0 },
    { key: "altitude_asl", label: "Altitud ASL (km)", scale: 1e-3 },
    { key: "specific_orbital_energy", label: "Energía vis-viva (MJ/kg)", scale: 1e-6 }
  ];

  const PROJECTIONS = {
    pca_2d: { kind: "pca", label: "PCA 2D (8 dimensiones)" },
    thermal_g: {
      kind: "pair",
      xKey: "thermal_stress_index",
      xScale: 1.0,
      xLabel: "Estrés térmico",
      yKey: "g_force",
      yScale: 1.0,
      yLabel: "Carga estructural (G)"
    },
    q_aoa: {
      kind: "pair",
      xKey: "dynamic_pressure",
      xScale: 1e-3,
      xLabel: "Presión dinámica Q (kPa)",
      yKey: "angle_of_attack",
      yScale: 1.0,
      yLabel: "Ángulo de ataque (°)"
    },
    vel_alt: {
      kind: "pair",
      xKey: "orbital_speed",
      xScale: 1.0,
      xLabel: "Velocidad orbital (m/s)",
      yKey: "altitude_asl",
      yScale: 1e-3,
      yLabel: "Altitud ASL (km)"
    }
  };

  function mulberry32(seed) {
    let state = seed >>> 0;
    return function () {
      state = (state + 0x6d2b79f5) >>> 0;
      let t = Math.imul(state ^ (state >>> 15), 1 | state);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }

  function jacobiTopTwoEigenvectors(cov) {
    const n = cov.length;
    const A = cov.map((row) => row.slice());
    const V = Array.from({ length: n }, (_, i) =>
      Array.from({ length: n }, (_, j) => (i === j ? 1.0 : 0.0))
    );

    const maxIter = 80;
    for (let iter = 0; iter < maxIter; iter += 1) {
      let p = 0;
      let q = 1;
      let maxOff = 0.0;
      for (let i = 0; i < n; i += 1) {
        for (let j = i + 1; j < n; j += 1) {
          const val = Math.abs(A[i][j]);
          if (val > maxOff) {
            maxOff = val;
            p = i;
            q = j;
          }
        }
      }
      if (maxOff < 1e-10) {
        break;
      }

      const app = A[p][p];
      const aqq = A[q][q];
      const apq = A[p][q];
      const tau = (aqq - app) / (2.0 * apq);
      const t = tau >= 0 ? 1.0 / (tau + Math.sqrt(1.0 + tau * tau)) : -1.0 / (-tau + Math.sqrt(1.0 + tau * tau));
      const c = 1.0 / Math.sqrt(1.0 + t * t);
      const s = t * c;

      for (let k = 0; k < n; k += 1) {
        if (k !== p && k !== q) {
          const akp = A[k][p];
          const akq = A[k][q];
          A[k][p] = c * akp - s * akq;
          A[p][k] = A[k][p];
          A[k][q] = s * akp + c * akq;
          A[q][k] = A[k][q];
        }
      }

      A[p][p] = c * c * app - 2.0 * s * c * apq + s * s * aqq;
      A[q][q] = s * s * app + 2.0 * s * c * apq + c * c * aqq;
      A[p][q] = 0.0;
      A[q][p] = 0.0;

      for (let k = 0; k < n; k += 1) {
        const vkp = V[k][p];
        const vkq = V[k][q];
        V[k][p] = c * vkp - s * vkq;
        V[k][q] = s * vkp + c * vkq;
      }
    }

    const pairs = [];
    let totalVar = 0.0;
    for (let i = 0; i < n; i += 1) {
      const eig = Math.max(0.0, A[i][i]);
      totalVar += eig;
      const vec = Array.from({ length: n }, (_, row) => V[row][i]);
      pairs.push({ eig, vec });
    }
    pairs.sort((a, b) => b.eig - a.eig);

    const pc1 = pairs[0] || { eig: 0, vec: Array(n).fill(0) };
    const pc2 = pairs[1] || { eig: 0, vec: Array(n).fill(0) };
    return {
      pc1Vec: pc1.vec,
      pc2Vec: pc2.vec,
      pc1Ratio: totalVar > 1e-12 ? pc1.eig / totalVar : 0.0,
      pc2Ratio: totalVar > 1e-12 ? pc2.eig / totalVar : 0.0
    };
  }

  function computePca2D(points) {
    const m = points.length;
    const d = FEATURE_SPECS.length;
    const raw = points.map((pt) =>
      FEATURE_SPECS.map((spec) => (Number(pt[spec.key]) || 0) * spec.scale)
    );

    const means = Array(d).fill(0.0);
    for (let i = 0; i < m; i += 1) {
      for (let j = 0; j < d; j += 1) {
        means[j] += raw[i][j];
      }
    }
    for (let j = 0; j < d; j += 1) {
      means[j] /= Math.max(1, m);
    }

    const stds = Array(d).fill(0.0);
    for (let i = 0; i < m; i += 1) {
      for (let j = 0; j < d; j += 1) {
        const diff = raw[i][j] - means[j];
        stds[j] += diff * diff;
      }
    }
    for (let j = 0; j < d; j += 1) {
      stds[j] = Math.sqrt(stds[j] / Math.max(1, m));
      if (stds[j] < 1e-9) {
        stds[j] = 1.0;
      }
    }

    const Z = raw.map((row) => row.map((v, j) => (v - means[j]) / stds[j]));

    const cov = Array.from({ length: d }, () => Array(d).fill(0.0));
    const denom = Math.max(1, m - 1);
    for (let i = 0; i < m; i += 1) {
      const row = Z[i];
      for (let a = 0; a < d; a += 1) {
        for (let b = a; b < d; b += 1) {
          cov[a][b] += row[a] * row[b];
        }
      }
    }
    for (let a = 0; a < d; a += 1) {
      for (let b = a; b < d; b += 1) {
        cov[a][b] /= denom;
        cov[b][a] = cov[a][b];
      }
    }

    const eig = jacobiTopTwoEigenvectors(cov);
    const coords = Z.map((row) => {
      let x = 0.0;
      let y = 0.0;
      for (let j = 0; j < d; j += 1) {
        x += row[j] * eig.pc1Vec[j];
        y += row[j] * eig.pc2Vec[j];
      }
      return { x, y };
    });

    return {
      coords,
      xLabel: `PC1 (${(eig.pc1Ratio * 100).toFixed(1)} % var.)`,
      yLabel: `PC2 (${(eig.pc2Ratio * 100).toFixed(1)} % var.)`
    };
  }

  function buildIsolationPartition(coords, points, seed, maxDepth) {
    const n = coords.length;
    const rng = mulberry32(seed);
    let xMin = Infinity;
    let xMax = -Infinity;
    let yMin = Infinity;
    let yMax = -Infinity;

    coords.forEach((c) => {
      if (c.x < xMin) xMin = c.x;
      if (c.x > xMax) xMax = c.x;
      if (c.y < yMin) yMin = c.y;
      if (c.y > yMax) yMax = c.y;
    });

    const xPad = Math.max((xMax - xMin) * 0.08, 1e-3);
    const yPad = Math.max((yMax - yMin) * 0.08, 1e-3);
    const rootBounds = {
      x0: xMin - xPad,
      x1: xMax + xPad,
      y0: yMin - yPad,
      y1: yMax + yPad
    };

    const cuts = [];
    const anomalyBoxes = [];
    const depths = Array(n).fill(0);

    function recurse(indices, bounds, depth) {
      if (indices.length <= 1 || depth >= maxDepth) {
        indices.forEach((idx) => {
          depths[idx] = depth;
        });
        const hasAnomaly = indices.some((idx) => Boolean(points[idx] && points[idx].is_anomaly));
        if (hasAnomaly) {
          anomalyBoxes.push({ bounds, depth, count: indices.length });
        }
        return;
      }

      let loX = Infinity;
      let hiX = -Infinity;
      let loY = Infinity;
      let hiY = -Infinity;
      indices.forEach((idx) => {
        const c = coords[idx];
        if (c.x < loX) loX = c.x;
        if (c.x > hiX) hiX = c.x;
        if (c.y < loY) loY = c.y;
        if (c.y > hiY) hiY = c.y;
      });

      const canSplitX = hiX - loX > 1e-9;
      const canSplitY = hiY - loY > 1e-9;
      if (!canSplitX && !canSplitY) {
        indices.forEach((idx) => {
          depths[idx] = depth;
        });
        return;
      }

      let axis;
      if (canSplitX && canSplitY) {
        axis = rng() < 0.5 ? "x" : "y";
      } else {
        axis = canSplitX ? "x" : "y";
      }

      const splitVal =
        axis === "x"
          ? loX + rng() * (hiX - loX)
          : loY + rng() * (hiY - loY);

      const left = [];
      const right = [];
      indices.forEach((idx) => {
        const v = axis === "x" ? coords[idx].x : coords[idx].y;
        if (v < splitVal) {
          left.push(idx);
        } else {
          right.push(idx);
        }
      });

      if (left.length === 0 || right.length === 0) {
        indices.forEach((idx) => {
          depths[idx] = depth;
        });
        return;
      }

      if (axis === "x") {
        cuts.push({
          x0: splitVal,
          y0: bounds.y0,
          x1: splitVal,
          y1: bounds.y1,
          depth
        });
        recurse(left, { x0: bounds.x0, x1: splitVal, y0: bounds.y0, y1: bounds.y1 }, depth + 1);
        recurse(right, { x0: splitVal, x1: bounds.x1, y0: bounds.y0, y1: bounds.y1 }, depth + 1);
      } else {
        cuts.push({
          x0: bounds.x0,
          y0: splitVal,
          x1: bounds.x1,
          y1: splitVal,
          depth
        });
        recurse(left, { x0: bounds.x0, x1: bounds.x1, y0: bounds.y0, y1: splitVal }, depth + 1);
        recurse(right, { x0: bounds.x0, x1: bounds.x1, y0: splitVal, y1: bounds.y1 }, depth + 1);
      }
    }

    const allIndices = Array.from({ length: n }, (_, i) => i);
    recurse(allIndices, rootBounds, 0);

    return { rootBounds, cuts, anomalyBoxes, depths };
  }

  class IsolationCutsPlot {
    constructor(containerId, projectionSelectId, treeSelectId, summaryId) {
      this.container = document.getElementById(containerId);
      this.projectionSelect = document.getElementById(projectionSelectId);
      this.treeSelect = document.getElementById(treeSelectId);
      this.summaryEl = document.getElementById(summaryId);
      this.points = [];
      this.lastRenderMs = 0;
      this.cursorIndex = -1;

      this.projectionKey = this.projectionSelect ? this.projectionSelect.value : "pca_2d";
      this.treeSeed = this.treeSelect ? Number(this.treeSelect.value) || 42 : 42;

      if (this.projectionSelect) {
        this.projectionSelect.addEventListener("change", () => {
          this.projectionKey = this.projectionSelect.value;
          this.render(true, this.cursorIndex);
        });
      }
      if (this.treeSelect) {
        this.treeSelect.addEventListener("change", () => {
          this.treeSeed = Number(this.treeSelect.value) || 42;
          this.render(true, this.cursorIndex);
        });
      }
    }

    setPoints(points) {
      this.points = Array.isArray(points) ? points.slice(-600) : [];
      this.render(true, -1);
    }

    appendPoint(point) {
      if (!point) {
        return;
      }
      this.points.push(point);
      if (this.points.length > 600) {
        this.points.shift();
      }
      this.render(false, -1);
    }

    render(force, cursorIndex = -1) {
      if (!this.container) {
        return;
      }
      this.cursorIndex = cursorIndex;

      if (typeof Plotly === "undefined") {
        this.container.innerHTML =
          '<div style="padding:1.5rem;color:#71717a;">Plotly no disponible sin conexión CDN.</div>';
        return;
      }

      const now = Date.now();
      if (!force && now - this.lastRenderMs < 700) {
        return;
      }
      this.lastRenderMs = now;

      if (this.points.length < 4) {
        if (this.summaryEl) {
          this.summaryEl.textContent =
            "Esperando al menos 4 muestras de telemetría para calcular los cortes de aislamiento.";
        }
        Plotly.react(
          this.container,
          [],
          {
            paper_bgcolor: "#ffffff",
            plot_bgcolor: "#ffffff",
            font: { color: "#111111", size: 11, family: "IBM Plex Sans, Segoe UI, sans-serif" },
            annotations: [
              {
                text: "Sin suficientes muestras para construir el árbol de aislamiento",
                showarrow: false,
                font: { color: "#71717a", size: 12 },
                xref: "paper",
                yref: "paper",
                x: 0.5,
                y: 0.5
              }
            ],
            xaxis: { visible: false },
            yaxis: { visible: false },
            margin: { l: 48, r: 20, t: 16, b: 44 }
          },
          { responsive: true, displaylogo: false }
        );
        return;
      }

      const spec = PROJECTIONS[this.projectionKey] || PROJECTIONS.pca_2d;
      let coords;
      let xLabel;
      let yLabel;

      if (spec.kind === "pca") {
        const pca = computePca2D(this.points);
        coords = pca.coords;
        xLabel = pca.xLabel;
        yLabel = pca.yLabel;
      } else {
        coords = this.points.map((pt) => ({
          x: (Number(pt[spec.xKey]) || 0) * spec.xScale,
          y: (Number(pt[spec.yKey]) || 0) * spec.yScale
        }));
        xLabel = spec.xLabel;
        yLabel = spec.yLabel;
      }

      const maxDepth = Math.min(7, Math.max(4, Math.ceil(Math.log2(this.points.length))));
      const partition = buildIsolationPartition(coords, this.points, this.treeSeed, maxDepth);

      const nomX = [];
      const nomY = [];
      const nomText = [];
      const anomX = [];
      const anomY = [];
      const anomText = [];
      let nomDepthSum = 0;
      let anomDepthSum = 0;

      this.points.forEach((pt, idx) => {
        const c = coords[idx];
        const depth = partition.depths[idx];
        const score = pt.anomaly_score !== null && pt.anomaly_score !== undefined
          ? Number(pt.anomaly_score).toFixed(4)
          : "-";
        const met = (Number(pt.mission_time) || 0).toFixed(1);
        const label =
          `MET: ${met} s<br>` +
          `Cortes hasta aislar (h): ${depth}<br>` +
          `Puntuación: ${score}<br>` +
          `Estrés térmico: ${(Number(pt.thermal_stress_index) || 0).toFixed(3)} · G: ${(Number(pt.g_force) || 0).toFixed(2)}`;

        if (pt.is_anomaly) {
          anomX.push(c.x);
          anomY.push(c.y);
          anomText.push(label);
          anomDepthSum += depth;
        } else {
          nomX.push(c.x);
          nomY.push(c.y);
          nomText.push(label);
          nomDepthSum += depth;
        }
      });

      const shapes = [];

      // Cajas sombreadas donde quedaron aisladas anomalías
      partition.anomalyBoxes.forEach((box) => {
        shapes.push({
          type: "rect",
          x0: box.bounds.x0,
          y0: box.bounds.y0,
          x1: box.bounds.x1,
          y1: box.bounds.y1,
          fillcolor: "rgba(185, 28, 28, 0.08)",
          line: { color: "#b91c1c", width: 1, dash: "dot" },
          layer: "below"
        });
      });

      // Cortes ortogonales del árbol de aislamiento (máx. 80 para mantener claridad visual)
      const visibleCuts = partition.cuts.slice(0, 80);
      visibleCuts.forEach((cut) => {
        const isShallow = cut.depth <= 2;
        shapes.push({
          type: "line",
          x0: cut.x0,
          y0: cut.y0,
          x1: cut.x1,
          y1: cut.y1,
          line: {
            color: isShallow ? "#3f3f46" : "#d4d4d8",
            width: isShallow ? 1.25 : 0.85,
            dash: isShallow ? "dash" : "solid"
          },
          layer: "below"
        });
      });

      const traces = [
        {
          type: "scatter",
          mode: "markers",
          name: "Muestras nominales",
          x: nomX,
          y: nomY,
          text: nomText,
          hovertemplate: "%{text}<extra>Nominal</extra>",
          marker: {
            size: 5,
            color: "#3f3f46",
            opacity: 0.65
          }
        }
      ];

      if (anomX.length > 0) {
        traces.push({
          type: "scatter",
          mode: "markers",
          name: "Anomalías aisladas",
          x: anomX,
          y: anomY,
          text: anomText,
          hovertemplate: "%{text}<extra>Anomalía</extra>",
          marker: {
            size: 9,
            color: "#b91c1c",
            symbol: "diamond",
            line: { color: "#ffffff", width: 1 }
          }
        });
      }

      if (cursorIndex >= 0 && cursorIndex < coords.length) {
        const cur = coords[cursorIndex];
        traces.push({
          type: "scatter",
          mode: "markers",
          name: "Instante seleccionado",
          x: [cur.x],
          y: [cur.y],
          hoverinfo: "skip",
          marker: {
            size: 11,
            color: "rgba(17,17,17,0)",
            symbol: "square",
            line: { color: "#111111", width: 2 }
          }
        });
      }

      if (this.summaryEl) {
        const avgNom = nomX.length > 0 ? (nomDepthSum / nomX.length).toFixed(1) : "-";
        const avgAnom = anomX.length > 0 ? (anomDepthSum / anomX.length).toFixed(1) : "-";
        this.summaryEl.textContent =
          `Cortes trazados: ${visibleCuts.length} · ` +
          `Profundidad media nominal: ${avgNom} · ` +
          `Profundidad media anomalías: ${avgAnom} (${anomX.length} aisladas)`;
      }

      const layout = {
        paper_bgcolor: "#ffffff",
        plot_bgcolor: "#ffffff",
        font: { color: "#111111", size: 11, family: "IBM Plex Sans, Segoe UI, sans-serif" },
        margin: { l: 56, r: 20, t: 18, b: 48 },
        showlegend: true,
        legend: {
          orientation: "h",
          x: 0,
          y: 1.08,
          bgcolor: "rgba(255,255,255,0)"
        },
        xaxis: {
          title: xLabel,
          range: [partition.rootBounds.x0, partition.rootBounds.x1],
          gridcolor: "#f0f0f2",
          zerolinecolor: "#d4d4d8",
          linecolor: "#d4d4d8",
          mirror: true
        },
        yaxis: {
          title: yLabel,
          range: [partition.rootBounds.y0, partition.rootBounds.y1],
          gridcolor: "#f0f0f2",
          zerolinecolor: "#d4d4d8",
          linecolor: "#d4d4d8",
          mirror: true
        },
        shapes: shapes
      };

      Plotly.react(this.container, traces, layout, {
        responsive: true,
        displaylogo: false
      });
    }
  }

  global.IsolationCutsPlot = IsolationCutsPlot;
})(window);
