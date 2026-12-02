(function (global) {
  "use strict";

  const KERBIN_RADIUS_M = 600000.0;
  const SCENE_PLANET_RADIUS = 6.0;
  const METERS_TO_SCENE = SCENE_PLANET_RADIUS / KERBIN_RADIUS_M;

  function createPlanetTexture() {
    const canvas = document.createElement("canvas");
    canvas.width = 512;
    canvas.height = 256;
    const ctx = canvas.getContext("2d");

    const ocean = ctx.createLinearGradient(0, 0, 0, canvas.height);
    ocean.addColorStop(0, "#1e3a5f");
    ocean.addColorStop(0.5, "#0b3b66");
    ocean.addColorStop(1, "#1e3a5f");
    ctx.fillStyle = ocean;
    ctx.fillRect(0, 0, canvas.width, canvas.height);

    ctx.fillStyle = "rgba(34, 139, 94, 0.72)";
    const continents = [
      [110, 120, 62, 34],
      [250, 95, 78, 42],
      [390, 140, 65, 36],
      [175, 175, 48, 22],
      [320, 185, 52, 20]
    ];
    continents.forEach(function (c) {
      ctx.beginPath();
      ctx.ellipse(c[0], c[1], c[2], c[3], 0.25, 0, Math.PI * 2);
      ctx.fill();
    });

    ctx.fillStyle = "rgba(226, 232, 240, 0.85)";
    ctx.fillRect(0, 0, canvas.width, 16);
    ctx.fillRect(0, canvas.height - 16, canvas.width, 16);

    ctx.strokeStyle = "rgba(125, 211, 252, 0.16)";
    ctx.lineWidth = 1;
    for (let x = 0; x <= canvas.width; x += 32) {
      ctx.beginPath();
      ctx.moveTo(x, 0);
      ctx.lineTo(x, canvas.height);
      ctx.stroke();
    }
    for (let y = 0; y <= canvas.height; y += 32) {
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(canvas.width, y);
      ctx.stroke();
    }

    const texture = new THREE.CanvasTexture(canvas);
    texture.needsUpdate = true;
    return texture;
  }

  function eciToScene(point) {
    const x = (Number(point.position_eci_x) || 0) * METERS_TO_SCENE;
    const y = (Number(point.position_eci_z) || 0) * METERS_TO_SCENE;
    const z = -(Number(point.position_eci_y) || 0) * METERS_TO_SCENE;
    return new THREE.Vector3(x, y, z);
  }

  class OrbitalScene3D {
    constructor(containerId, overlayId) {
      this.container = document.getElementById(containerId);
      this.overlay = document.getElementById(overlayId);
      this.cameraMode = "free";
      this.spherical = { radius: 19.5, theta: 0.9, phi: 1.08 };
      this.dragging = false;
      this.lastPointer = { x: 0, y: 0 };
      this.trailVectors = [];
      this.anomalyMeshes = [];
      this.currentShipPos = new THREE.Vector3(SCENE_PLANET_RADIUS + 0.3, 0, 0);

      if (!this.container) {
        return;
      }
      if (typeof THREE === "undefined") {
        this.container.innerHTML =
          '<div style="padding:1.5rem;color:#94a3b8;">Three.js no disponible sin conexión CDN. Los datos y controles siguen operativos.</div>';
        return;
      }

      this._initScene();
      this._bindCameraControls();
      this._animate();
    }

    _initScene() {
      const width = this.container.clientWidth || 720;
      const height = this.container.clientHeight || 480;

      this.scene = new THREE.Scene();
      this.scene.background = new THREE.Color(0x0b1018);

      this.camera = new THREE.PerspectiveCamera(45, width / height, 0.1, 400);
      this.renderer = new THREE.WebGLRenderer({ antialias: true });
      this.renderer.setSize(width, height);
      this.renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
      this.container.appendChild(this.renderer.domElement);

      const ambient = new THREE.AmbientLight(0x94a3b8, 0.85);
      const sun = new THREE.DirectionalLight(0xffffff, 1.35);
      sun.position.set(28, 16, 22);
      this.scene.add(ambient);
      this.scene.add(sun);

      this._buildStarfield();
      this._buildPlanet();
      this._buildAxes();
      this._buildSpacecraft();
      this._buildTrailAndOrbit();

      window.addEventListener("resize", () => {
        if (!this.container || !this.renderer) {
          return;
        }
        const w = this.container.clientWidth || 720;
        const h = this.container.clientHeight || 480;
        this.camera.aspect = w / h;
        this.camera.updateProjectionMatrix();
        this.renderer.setSize(w, h);
      });
    }

    _buildStarfield() {
      const count = 900;
      const positions = new Float32Array(count * 3);
      for (let i = 0; i < count; i += 1) {
        const r = 80 + Math.random() * 140;
        const u = Math.random() * Math.PI * 2;
        const v = Math.acos(2 * Math.random() - 1);
        positions[i * 3] = r * Math.sin(v) * Math.cos(u);
        positions[i * 3 + 1] = r * Math.cos(v);
        positions[i * 3 + 2] = r * Math.sin(v) * Math.sin(u);
      }
      const geom = new THREE.BufferGeometry();
      geom.setAttribute("position", new THREE.BufferAttribute(positions, 3));
      const mat = new THREE.PointsMaterial({ color: 0xcbd5e1, size: 0.45, transparent: true, opacity: 0.8 });
      this.scene.add(new THREE.Points(geom, mat));
    }

    _buildPlanet() {
      const planetGeom = new THREE.SphereGeometry(SCENE_PLANET_RADIUS, 48, 36);
      const planetMat = new THREE.MeshPhongMaterial({
        map: createPlanetTexture(),
        shininess: 18
      });
      this.planetMesh = new THREE.Mesh(planetGeom, planetMat);
      this.scene.add(this.planetMesh);

      const atmoGeom = new THREE.SphereGeometry(SCENE_PLANET_RADIUS + 0.7, 36, 28);
      const atmoMat = new THREE.MeshBasicMaterial({
        color: 0x60a5fa,
        transparent: true,
        opacity: 0.09,
        side: THREE.BackSide
      });
      this.scene.add(new THREE.Mesh(atmoGeom, atmoMat));

      const eqGeom = new THREE.RingGeometry(SCENE_PLANET_RADIUS + 0.02, SCENE_PLANET_RADIUS + 0.05, 96);
      const eqMat = new THREE.MeshBasicMaterial({
        color: 0x94a3b8,
        side: THREE.DoubleSide,
        transparent: true,
        opacity: 0.28
      });
      const eqRing = new THREE.Mesh(eqGeom, eqMat);
      eqRing.rotation.x = Math.PI / 2;
      this.scene.add(eqRing);
    }

    _buildAxes() {
      const axes = new THREE.AxesHelper(SCENE_PLANET_RADIUS + 2.4);
      axes.material.transparent = true;
      axes.material.opacity = 0.35;
      this.scene.add(axes);
    }

    _buildSpacecraft() {
      this.shipGroup = new THREE.Group();

      const body = new THREE.Mesh(
        new THREE.CylinderGeometry(0.11, 0.14, 0.52, 16),
        new THREE.MeshStandardMaterial({ color: 0xe2e8f0, metalness: 0.45, roughness: 0.3 })
      );
      const nose = new THREE.Mesh(
        new THREE.ConeGeometry(0.11, 0.28, 16),
        new THREE.MeshStandardMaterial({ color: 0x38bdf8, metalness: 0.3, roughness: 0.35 })
      );
      nose.position.y = 0.4;

      this.plumeMesh = new THREE.Mesh(
        new THREE.ConeGeometry(0.09, 0.45, 12),
        new THREE.MeshBasicMaterial({ color: 0xf97316, transparent: true, opacity: 0.85 })
      );
      this.plumeMesh.rotation.x = Math.PI;
      this.plumeMesh.position.y = -0.45;
      this.plumeMesh.visible = false;

      this.shipGroup.add(body);
      this.shipGroup.add(nose);
      this.shipGroup.add(this.plumeMesh);
      this.shipGroup.position.copy(this.currentShipPos);
      this.scene.add(this.shipGroup);

      this.velocityArrow = new THREE.ArrowHelper(
        new THREE.Vector3(0, 1, 0),
        this.currentShipPos,
        1.2,
        0x22c55e,
        0.28,
        0.16
      );
      this.scene.add(this.velocityArrow);
    }

    _buildTrailAndOrbit() {
      this.trailGeometry = new THREE.BufferGeometry();
      this.trailMaterial = new THREE.LineBasicMaterial({ color: 0x60a5fa });
      this.trailLine = new THREE.Line(this.trailGeometry, this.trailMaterial);
      this.scene.add(this.trailLine);

      this.orbitGeometry = new THREE.BufferGeometry();
      this.orbitMaterial = new THREE.LineDashedMaterial({
        color: 0xf59e0b,
        dashSize: 0.3,
        gapSize: 0.18,
        transparent: true,
        opacity: 0.65
      });
      this.orbitLine = new THREE.Line(this.orbitGeometry, this.orbitMaterial);
      this.scene.add(this.orbitLine);

      this.anomalyGroup = new THREE.Group();
      this.scene.add(this.anomalyGroup);
    }

    _bindCameraControls() {
      const dom = this.renderer.domElement;
      dom.addEventListener("pointerdown", (ev) => {
        this.dragging = true;
        this.lastPointer = { x: ev.clientX, y: ev.clientY };
      });
      window.addEventListener("pointerup", () => {
        this.dragging = false;
      });
      window.addEventListener("pointermove", (ev) => {
        if (!this.dragging) {
          return;
        }
        const dx = ev.clientX - this.lastPointer.x;
        const dy = ev.clientY - this.lastPointer.y;
        this.lastPointer = { x: ev.clientX, y: ev.clientY };
        this.spherical.theta -= dx * 0.006;
        this.spherical.phi = Math.max(0.15, Math.min(Math.PI - 0.15, this.spherical.phi - dy * 0.006));
      });
      dom.addEventListener(
        "wheel",
        (ev) => {
          ev.preventDefault();
          this.spherical.radius = Math.max(8.5, Math.min(60, this.spherical.radius + ev.deltaY * 0.01));
        },
        { passive: false }
      );

      document.querySelectorAll("[data-camera-mode]").forEach((btn) => {
        btn.addEventListener("click", () => {
          this.cameraMode = btn.getAttribute("data-camera-mode") || "free";
          if (this.cameraMode === "polar") {
            this.spherical.phi = 0.22;
            this.spherical.radius = 22;
          }
        });
      });
    }

    setTrail(points) {
      if (!this.scene) {
        return;
      }
      this.trailVectors = [];
      this.anomalyGroup.clear();
      (points || []).forEach((pt) => {
        const vec = eciToScene(pt);
        this.trailVectors.push(vec);
        if (pt.is_anomaly) {
          this._addAnomalyMarker(vec);
        }
      });
      this._refreshTrailGeometry();
      if (points && points.length > 0) {
        this.updatePoint(points[points.length - 1], false);
      }
    }

    updatePoint(point, appendTrail = true) {
      if (!this.scene || !point) {
        return;
      }
      const pos = eciToScene(point);
      this.currentShipPos.copy(pos);
      this.shipGroup.position.copy(pos);

      const vx = Number(point.velocity_eci_x) || 0;
      const vy = Number(point.velocity_eci_z) || 0;
      const vz = -(Number(point.velocity_eci_y) || 0);
      const velVec = new THREE.Vector3(vx, vy, vz);
      if (velVec.lengthSq() > 1e-4) {
        const dir = velVec.clone().normalize();
        this.velocityArrow.position.copy(pos);
        this.velocityArrow.setDirection(dir);
        this.velocityArrow.setLength(Math.min(2.2, Math.max(0.7, velVec.length() / 1200.0)), 0.25, 0.14);
        const targetQuat = new THREE.Quaternion().setFromUnitVectors(
          new THREE.Vector3(0, 1, 0),
          dir
        );
        this.shipGroup.quaternion.copy(targetQuat);
      }

      const activeBurn = (Number(point.g_force) || 0) > 0.25 && (Number(point.twr) || 0) > 0.05;
      this.plumeMesh.visible = activeBurn;
      if (activeBurn) {
        this.plumeMesh.scale.y = 0.75 + Math.random() * 0.5;
      }

      if (appendTrail) {
        this.trailVectors.push(pos.clone());
        if (this.trailVectors.length > 900) {
          this.trailVectors.shift();
        }
        if (point.is_anomaly) {
          this._addAnomalyMarker(pos);
        }
        this._refreshTrailGeometry();
      }

      this._updateKeplerOrbit(point);
      if (this.overlay) {
        const altKm = ((Number(point.altitude_asl) || 0) / 1000.0).toFixed(2);
        const vel = (Number(point.orbital_speed) || 0).toFixed(1);
        const met = (Number(point.mission_time) || 0).toFixed(1);
        this.overlay.textContent = `MET: ${met} s | Altitud: ${altKm} km | Vel.: ${vel} m/s`;
      }
    }

    _addAnomalyMarker(vec) {
      if (this.anomalyGroup.children.length > 80) {
        this.anomalyGroup.remove(this.anomalyGroup.children[0]);
      }
      const marker = new THREE.Mesh(
        new THREE.SphereGeometry(0.16, 10, 10),
        new THREE.MeshBasicMaterial({ color: 0xef4444 })
      );
      marker.position.copy(vec);
      this.anomalyGroup.add(marker);
    }

    _refreshTrailGeometry() {
      if (this.trailVectors.length < 2) {
        return;
      }
      this.trailGeometry.setFromPoints(this.trailVectors);
      this.trailGeometry.computeBoundingSphere();
    }

    _updateKeplerOrbit(point) {
      const sma = Number(point.semi_major_axis) || 0;
      const ecc = Number(point.eccentricity) || 0;
      const inc = Number(point.inclination) || 0;
      if (sma <= KERBIN_RADIUS_M * 0.7 || ecc >= 0.98) {
        this.orbitLine.visible = false;
        return;
      }
      this.orbitLine.visible = true;
      const pts = [];
      const segments = 96;
      const p = sma * (1 - ecc * ecc);
      for (let i = 0; i <= segments; i += 1) {
        const nu = (i / segments) * Math.PI * 2;
        const r = (p / (1 + ecc * Math.cos(nu))) * METERS_TO_SCENE;
        const xOrb = r * Math.cos(nu);
        const yOrb = r * Math.sin(nu);
        const xEci = xOrb;
        const yEci = yOrb * Math.cos(inc);
        const zEci = yOrb * Math.sin(inc);
        pts.push(new THREE.Vector3(xEci, zEci, -yEci));
      }
      this.orbitGeometry.setFromPoints(pts);
      this.orbitLine.computeLineDistances();
    }

    _animate() {
      requestAnimationFrame(() => this._animate());
      if (!this.renderer || !this.scene || !this.camera) {
        return;
      }

      if (this.planetMesh) {
        this.planetMesh.rotation.y += 0.0005;
      }

      if (this.cameraMode === "follow") {
        const offset = this.currentShipPos.clone().normalize().multiplyScalar(5.5);
        offset.y += 2.6;
        this.camera.position.lerp(this.currentShipPos.clone().add(offset), 0.08);
        this.camera.lookAt(this.currentShipPos);
      } else {
        const r = this.spherical.radius;
        const phi = this.spherical.phi;
        const theta = this.spherical.theta;
        this.camera.position.set(
          r * Math.sin(phi) * Math.cos(theta),
          r * Math.cos(phi),
          r * Math.sin(phi) * Math.sin(theta)
        );
        this.camera.lookAt(0, 0, 0);
      }

      this.renderer.render(this.scene, this.camera);
    }
  }

  global.OrbitalScene3D = OrbitalScene3D;
})(window);
