"use strict";

(() => {
  const SVG_NS = "http://www.w3.org/2000/svg";
  const COLORS = ["#2f6b9a", "#d9534f", "#3b8f63", "#d78a28", "#8662a9", "#3299a8"];
  const ZONE_COLORS = ["#84909b", "#8dbbd3", "#56a36d", "#e0a13a", "#c94c49"];
  const EXERCISES = ["Barbell Bench Press", "Barbell Squat", "Barbell Deadlift", "Barbell Preacher Curl"];
  const $ = (id) => document.getElementById(id);
  const chartSelect = $("chart-select");
  const startInput = $("start-date");
  const endInput = $("end-date");
  const intervalSelect = $("interval-select");
  const activitySelect = $("activity-select");
  const activityControl = $("activity-control");
  const chartArea = $("chart-area");
  let data;

  function svgNode(name, attrs = {}, text = null) {
    const node = document.createElementNS(SVG_NS, name);
    for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, String(value));
    if (text !== null) node.textContent = String(text);
    return node;
  }

  function text(svg, x, y, value, attrs = {}) {
    svg.appendChild(svgNode("text", { x, y, ...attrs }, value));
  }

  function finite(value) {
    return value !== null && value !== undefined && Number.isFinite(Number(value));
  }

  function isoDate(date) {
    return date.toISOString().slice(0, 10);
  }

  function parseDate(value) {
    return new Date(`${value}T00:00:00Z`);
  }

  function currentRange() {
    return { start: startInput.value, end: endInput.value };
  }

  function inRange(row, range) {
    return row.date >= range.start && row.date <= range.end;
  }

  function periodKey(value, interval) {
    const date = parseDate(value);
    if (interval === "day") return value;
    if (interval === "week") {
      const mondayOffset = (date.getUTCDay() + 6) % 7;
      date.setUTCDate(date.getUTCDate() - mondayOffset);
      return isoDate(date);
    }
    if (interval === "year") return `${value.slice(0, 4)}-01-01`;
    return `${value.slice(0, 7)}-01`;
  }

  function periodLabel(key, interval) {
    if (interval === "year") return key.slice(0, 4);
    if (interval === "month") return key.slice(0, 7);
    return key;
  }

  function grouped(rows, interval, valueFn, reducer = "sum") {
    const groups = new Map();
    for (const row of rows) {
      const raw = valueFn(row);
      if (!finite(raw)) continue;
      const key = periodKey(row.date, interval);
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(Number(raw));
    }
    return [...groups.entries()].sort((a, b) => a[0].localeCompare(b[0])).map(([key, values]) => ({
      key,
      label: periodLabel(key, interval),
      value: reducer === "mean" ? values.reduce((a, b) => a + b, 0) / values.length : reducer === "median" ? median(values) : values.reduce((a, b) => a + b, 0),
    }));
  }

  function median(values) {
    if (!values.length) return null;
    const sorted = [...values].sort((a, b) => a - b);
    const middle = Math.floor(sorted.length / 2);
    return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
  }

  function smooth(values, windowSize = 3) {
    return values.map((item, index) => {
      const lower = Math.max(0, index - Math.floor(windowSize / 2));
      const upper = Math.min(values.length, index + Math.floor(windowSize / 2) + 1);
      const near = values.slice(lower, upper).map((entry) => entry.value).filter(finite);
      return { ...item, value: near.length ? near.reduce((a, b) => a + b, 0) / near.length : null };
    });
  }

  function activityRows(range, type = null) {
    return data.garmin.filter((row) => inRange(row, range) && (!type || row.type === type));
  }

  function showMessage(message, error = false) {
    chartArea.replaceChildren();
    const p = document.createElement("p");
    p.className = error ? "error" : "muted";
    p.textContent = message;
    chartArea.appendChild(p);
  }

  function chartHeading(title) {
    chartArea.replaceChildren();
    const h = document.createElement("h2");
    h.className = "chart-title";
    h.textContent = title;
    chartArea.appendChild(h);
  }

  function chartNote(message, target = chartArea) {
    const p = document.createElement("p");
    p.className = "chart-note";
    p.textContent = message;
    target.appendChild(p);
  }

  function downsample(keys, maximum = 360) {
    if (keys.length <= maximum) return keys;
    const step = (keys.length - 1) / (maximum - 1);
    return Array.from({ length: maximum }, (_, index) => keys[Math.round(index * step)]);
  }

  function drawSeries(title, series, options = {}) {
    let target = chartArea;
    if (options.append) {
      target = document.createElement("section");
      target.className = "chart-panel";
      const heading = document.createElement("h3");
      heading.className = "chart-title";
      heading.textContent = title;
      target.appendChild(heading);
      chartArea.appendChild(target);
    } else {
      chartHeading(title);
    }
    const usable = series.map((item, index) => ({
      name: item.name,
      color: item.color || COLORS[index % COLORS.length],
      values: (item.values || []).filter((point) => finite(point.value)),
    }));
    const allKeys = [...new Set(usable.flatMap((item) => item.values.map((point) => point.key)))].sort();
    if (!allKeys.length) {
      if (options.append) {
        const message = document.createElement("p");
        message.className = "muted";
        message.textContent = "Ingen data för det valda intervallet.";
        target.appendChild(message);
      } else {
        showMessage("Ingen data för det valda intervallet.");
      }
      return;
    }
    const keys = downsample(allKeys, options.maxPoints || 360);
    const keySet = new Set(keys);
    for (const item of usable) item.values = item.values.filter((point) => keySet.has(point.key));

    const width = 760;
    const height = 330;
    const margin = { top: 28, right: 22, bottom: 58, left: 52 };
    const plotWidth = width - margin.left - margin.right;
    const plotHeight = height - margin.top - margin.bottom;
    const svg = svgNode("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": title });
    const valuesForDomain = usable.flatMap((item) => item.values.map((point) => Number(point.value)));
    const stackedTotals = new Map();
    if (options.kind === "stacked") {
      for (const item of usable) {
        for (const point of item.values) stackedTotals.set(point.key, (stackedTotals.get(point.key) || 0) + Number(point.value));
      }
    }
    let yMin = options.zero ? 0 : Math.min(...valuesForDomain);
    let yMax = options.kind === "stacked" ? Math.max(...stackedTotals.values()) : Math.max(...valuesForDomain);
    if (options.independent && usable.length > 1) {
      yMin = Math.min(...usable[0].values.map((point) => Number(point.value)));
      yMax = Math.max(...usable[0].values.map((point) => Number(point.value)));
    }
    if (yMin === yMax) { yMin -= 1; yMax += 1; }
    const padding = (yMax - yMin) * 0.08;
    if (!options.zero) { yMin -= padding; yMax += padding; }
    else yMax += padding;
    const y = (value, seriesIndex = 0) => {
      let min = yMin;
      let max = yMax;
      if (options.independent && usable.length > 1) {
        const seriesValues = usable[seriesIndex].values.map((point) => Number(point.value));
        min = Math.min(...seriesValues);
        max = Math.max(...seriesValues);
        if (min === max) { min -= 1; max += 1; }
        const extra = (max - min) * 0.08;
        min -= extra; max += extra;
      }
      return margin.top + (max - Number(value)) * plotHeight / (max - min);
    };
    const xCenter = (index) => margin.left + (index + 0.5) * plotWidth / keys.length;

    for (let tick = 0; tick <= 4; tick += 1) {
      const value = yMin + (yMax - yMin) * tick / 4;
      const yy = y(value);
      svg.appendChild(svgNode("line", { x1: margin.left, x2: width - margin.right, y1: yy, y2: yy, class: "grid-line" }));
      text(svg, margin.left - 7, yy + 4, Number(value).toFixed(Math.abs(value) < 10 ? 1 : 0), { "text-anchor": "end" });
    }
    svg.appendChild(svgNode("line", { x1: margin.left, x2: margin.left, y1: margin.top, y2: height - margin.bottom, class: "axis-line" }));
    svg.appendChild(svgNode("line", { x1: margin.left, x2: width - margin.right, y1: height - margin.bottom, y2: height - margin.bottom, class: "axis-line" }));

    const pointMaps = usable.map((item) => new Map(item.values.map((point) => [point.key, point])));
    if (options.kind === "line") {
      usable.forEach((item, seriesIndex) => {
        const points = keys.map((key, index) => ({ key, point: pointMaps[seriesIndex].get(key), x: xCenter(index) })).filter((entry) => entry.point);
        if (!points.length) return;
        const path = points.map((entry, index) => `${index ? "L" : "M"}${entry.x.toFixed(1)},${y(entry.point.value, seriesIndex).toFixed(1)}`).join(" ");
        svg.appendChild(svgNode("path", { d: path, fill: "none", stroke: item.color, "stroke-width": 2.5, "stroke-linejoin": "round", "stroke-linecap": "round" }));
        if (points.length <= 70) {
          for (const entry of points) {
            const circle = svgNode("circle", { cx: entry.x, cy: y(entry.point.value, seriesIndex), r: 3, fill: item.color });
            circle.appendChild(svgNode("title", {}, `${entry.point.label}: ${Number(entry.point.value).toFixed(1)}`));
            svg.appendChild(circle);
          }
        }
      });
    } else {
      const groupWidth = plotWidth / keys.length;
      if (options.kind === "stacked") {
        keys.forEach((key, index) => {
          let bottom = 0;
          for (let seriesIndex = 0; seriesIndex < usable.length; seriesIndex += 1) {
            const point = pointMaps[seriesIndex].get(key);
            if (!point) continue;
            const value = Number(point.value);
            const top = bottom + value;
            const rect = svgNode("rect", {
              x: xCenter(index) - Math.min(24, groupWidth * 0.34),
              y: y(top),
              width: Math.min(48, groupWidth * 0.68),
              height: Math.max(0.5, y(bottom) - y(top)),
              fill: usable[seriesIndex].color,
              rx: 1,
            });
            rect.appendChild(svgNode("title", {}, `${usable[seriesIndex].name} · ${point.label}: ${value.toFixed(1)}`));
            svg.appendChild(rect);
            bottom = top;
          }
        });
      } else {
        keys.forEach((key, index) => {
          const present = usable.map((item, seriesIndex) => ({ item, seriesIndex, point: pointMaps[seriesIndex].get(key) })).filter((entry) => entry.point);
          const barWidth = Math.min(32, groupWidth * 0.72 / Math.max(1, present.length));
          present.forEach(({ item, seriesIndex, point }, subIndex) => {
            const value = Number(point.value);
            const rect = svgNode("rect", {
              x: xCenter(index) - barWidth * present.length / 2 + subIndex * barWidth,
              y: y(value, seriesIndex),
              width: Math.max(0.5, barWidth - 1),
              height: Math.max(0.5, y(options.zero ? 0 : yMin, seriesIndex) - y(value, seriesIndex)),
              fill: item.color,
              rx: 1,
            });
            rect.appendChild(svgNode("title", {}, `${item.name} · ${point.label}: ${value.toFixed(1)}`));
            svg.appendChild(rect);
          });
        });
      }
    }

    const xStep = Math.max(1, Math.ceil(keys.length / 6));
    for (let index = 0; index < keys.length; index += xStep) {
      text(svg, xCenter(index), height - margin.bottom + 17, periodLabel(keys[index], options.interval || "month"), { "text-anchor": "middle" });
    }
    target.appendChild(svg);
    if (usable.length > 1) {
      const legend = document.createElement("div");
      legend.className = "series-legend";
      usable.forEach((item) => {
        const label = document.createElement("span");
        label.className = "legend-item";
        const swatch = document.createElement("span");
        swatch.className = "legend-dot";
        swatch.style.backgroundColor = item.color;
        label.append(swatch, document.createTextNode(item.name));
        legend.appendChild(label);
      });
      target.appendChild(legend);
    }
    if (allKeys.length > keys.length) chartNote(`Visar ${keys.length} av ${allKeys.length} punkter för att hålla diagrammet lätt på mobilen.`, target);
    if (options.independent && usable.length > 1) chartNote("Serierna använder separata skalor.", target);
  }

  function drawHorizontalBars(title, items) {
    chartHeading(title);
    if (!items.length) { showMessage("Ingen data för det valda intervallet."); return; }
    const sorted = [...items].sort((a, b) => b.value - a.value);
    const width = 760;
    const rowHeight = 34;
    const height = Math.max(150, 50 + sorted.length * rowHeight);
    const left = 160;
    const plotWidth = width - left - 45;
    const maxValue = Math.max(1, ...sorted.map((item) => item.value));
    const svg = svgNode("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": title });
    sorted.forEach((item, index) => {
      const y = 28 + index * rowHeight;
      text(svg, left - 8, y + 15, item.label, { "text-anchor": "end" });
      const barWidth = plotWidth * item.value / maxValue;
      svg.appendChild(svgNode("rect", { x: left, y, width: Math.max(1, barWidth), height: 22, rx: 3, fill: COLORS[index % COLORS.length] }));
      text(svg, left + barWidth + 6, y + 15, item.value);
    });
    chartArea.appendChild(svg);
  }

  function drawTimeline() {
    const title = "Data över år";
    chartHeading(title);
    const sources = [
      ["Apple Hälsa", data.sources.apple],
      ["Garmin", data.sources.garmin],
      ["Gym", data.sources.gym],
    ].filter(([, source]) => source && source.min && source.max);
    if (!sources.length) { showMessage("Ingen källdata hittades."); return; }
    const allDates = sources.flatMap(([, source]) => [source.min, source.max]);
    const minTime = Math.min(...allDates.map((value) => parseDate(value).getTime()));
    const maxTime = Math.max(...allDates.map((value) => parseDate(value).getTime()));
    const total = Math.max(1, maxTime - minTime);
    const width = 760;
    const height = 230;
    const left = 120;
    const right = 20;
    const plotWidth = width - left - right;
    const svg = svgNode("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": title });
    const range = currentRange();
    const selectedStart = Math.max(0, (parseDate(range.start).getTime() - minTime) / total) * plotWidth + left;
    const selectedEnd = Math.min(1, (parseDate(range.end).getTime() - minTime) / total) * plotWidth + left;
    svg.appendChild(svgNode("rect", { x: selectedStart, y: 16, width: Math.max(1, selectedEnd - selectedStart), height: 174, fill: "#f8dfd8", opacity: 0.7 }));
    sources.forEach(([label, source], index) => {
      const y = 38 + index * 48;
      text(svg, left - 10, y + 15, label, { "text-anchor": "end" });
      const x1 = left + (parseDate(source.min).getTime() - minTime) / total * plotWidth;
      const x2 = left + (parseDate(source.max).getTime() - minTime) / total * plotWidth;
      svg.appendChild(svgNode("rect", { x: x1, y, width: Math.max(3, x2 - x1), height: 23, fill: COLORS[index], rx: 4 }));
    });
    svg.appendChild(svgNode("line", { x1: left, x2: width - right, y1: 194, y2: 194, class: "axis-line" }));
    for (let index = 0; index <= 5; index += 1) {
      const x = left + plotWidth * index / 5;
      const year = new Date(minTime + total * index / 5).getUTCFullYear();
      text(svg, x, 215, year, { "text-anchor": "middle" });
    }
    chartArea.appendChild(svg);
    chartNote("Färgade områden visar tillgängliga data; skuggningen visar vald period.");
  }

  function medianSeries(rows, interval, valueForRow, name, color) {
    const groups = new Map();
    for (const row of rows) {
      const value = valueForRow(row);
      if (!finite(value)) continue;
      const key = periodKey(row.date, interval);
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(Number(value));
    }
    return {
      name,
      color,
      values: [...groups.entries()].sort((a, b) => a[0].localeCompare(b[0])).map(([key, values]) => ({ key, label: periodLabel(key, interval), value: median(values) })),
    };
  }

  function renderActivityCounts(range) {
    const counts = new Map();
    for (const row of activityRows(range)) counts.set(row.type || "okänd", (counts.get(row.type || "okänd") || 0) + 1);
    drawHorizontalBars("Antal aktiviteter av typ", [...counts.entries()].map(([label, value]) => ({ label, value })));
  }

  function renderPulseTempo(range, interval, activity) {
    const rows = activityRows(range, activity).filter((row) => row.distanceKm > 0 && row.durationSeconds > 0);
    const zoneSeries = Array.from({ length: 5 }, (_, zone) => medianSeries(
      rows,
      interval,
      (row) => row.zonesSeconds[zone] === null ? null : row.zonesSeconds[zone] / 60,
      `Zon ${zone + 1}`,
      ZONE_COLORS[zone],
    ));
    chartHeading(`Pulszoner och tempo · ${activity}`);
    drawSeries("Median tid i pulszoner", zoneSeries, { kind: "bar", zero: true, interval, append: true });
    const tempo = medianSeries(rows, interval, (row) => row.durationSeconds / 60 / row.distanceKm, "min/km", "#c94c49");
    drawSeries("Median tempo", [tempo], { kind: "line", interval, append: true });
  }

  function renderDistanceCounts(range, interval, activity) {
    const buckets = ["<3 km", "3–5 km", "6–10 km", ">10 km"];
    const counts = new Map();
    for (const row of activityRows(range, activity)) {
      if (!finite(row.distanceKm)) continue;
      const km = Number(row.distanceKm);
      const bucket = km < 2.8 ? buckets[0] : km < 5.8 ? buckets[1] : km < 10 ? buckets[2] : buckets[3];
      const key = periodKey(row.date, interval);
      const record = counts.get(key) || Object.fromEntries(buckets.map((value) => [value, 0]));
      record[bucket] += 1;
      counts.set(key, record);
    }
    const keys = [...counts.keys()].sort();
    drawSeries(`Aktivitetsdistanser per ${intervalSelect.options[intervalSelect.selectedIndex].text} · ${activity}`,
      buckets.map((bucket, index) => ({
        name: bucket,
        color: ["#3b8f63", "#d6b43d", "#d78a28", "#c94c49"][index],
        values: keys.map((key) => ({ key, label: periodLabel(key, interval), value: counts.get(key)[bucket] })),
      })),
      { kind: "stacked", zero: true, interval, maxPoints: 300 });
  }

  function renderGymRunning(range, interval) {
    const gymDays = data.gym.days.filter((date) => date >= range.start && date <= range.end).map((date) => ({ date }));
    const runningDays = activityRows(range, "running");
    drawSeries(`Gym och löpning per ${intervalSelect.options[intervalSelect.selectedIndex].text}`,
      [
        { name: "Gymdagar", color: "#3b8f63", values: grouped(gymDays, interval, () => 1) },
        { name: "Löpningar", color: "#2f6b9a", values: grouped(runningDays, interval, () => 1) },
      ],
      { kind: "bar", zero: true, interval });
  }

  function renderWalkRunDistance(range, interval) {
    const walking = data.apple.walkingRunning.filter((row) => inRange(row, range));
    const running = activityRows(range, "running");
    drawSeries(`Gång/löpsträcka per ${intervalSelect.options[intervalSelect.selectedIndex].text}`,
      [
        { name: "Gång", color: "#3b8f63", values: grouped(walking, interval, (row) => row.value) },
        { name: "Löpning", color: "#2f6b9a", values: grouped(running, interval, (row) => row.distanceKm) },
      ],
      { kind: "bar", zero: true, interval });
  }

  function renderDistanceHistogram(range, activity) {
    const counts = new Map();
    for (const row of activityRows(range, activity)) {
      if (!finite(row.distanceKm)) continue;
      const km = Math.round(Number(row.distanceKm));
      counts.set(km, (counts.get(km) || 0) + 1);
    }
    const values = [...counts.entries()].sort((a, b) => a[0] - b[0]).map(([km, count]) => ({ key: String(km), label: `${km} km`, value: count }));
    drawSeries(`Löprundor efter distans · ${activity}`,
      [{ name: "Antal", color: "#2f6b9a", values }],
      { kind: "bar", zero: true, interval: "day", maxPoints: 100 });
  }

  function renderBloodPressure(range, interval) {
    const systolic = grouped(data.apple.systolic.filter((row) => inRange(row, range)), interval, (row) => row.value, "mean");
    const diastolic = grouped(data.apple.diastolic.filter((row) => inRange(row, range)), interval, (row) => row.value, "mean");
    drawSeries(`Medel blodtryck per ${intervalSelect.options[intervalSelect.selectedIndex].text}`,
      [
        { name: "Systoliskt", color: "#c94c49", values: systolic },
        { name: "Diastoliskt", color: "#8dbbd3", values: diastolic },
      ],
      { kind: "line", interval });
  }

  function renderWeightFat(range, interval) {
    const weight = grouped(data.apple.weight.filter((row) => inRange(row, range) && row.value >= 70), interval, (row) => row.value, "mean");
    const fat = grouped(data.apple.bodyFat.filter((row) => inRange(row, range)), interval, (row) => row.value * 100, "mean");
    drawSeries(`Vikt och fettprocent per ${intervalSelect.options[intervalSelect.selectedIndex].text}`,
      [
        { name: "Vikt (kg)", color: "#c94c49", values: smooth(weight) },
        { name: "Fett (%)", color: "#7d8996", values: smooth(fat) },
      ],
      { kind: "line", independent: true, interval });
  }

  function renderGym1rm(range, interval, kind) {
    const records = data.gym.monthlyMax.filter((row) => inRange(row, range) && EXERCISES.includes(row.exercise));
    const series = EXERCISES.map((exercise, index) => ({
      name: exercise,
      color: COLORS[index],
      values: records.filter((row) => row.exercise === exercise).map((row) => ({ key: row.date, label: row.date.slice(0, 7), value: row.repMax })),
    }));
    drawSeries(kind === "bar" ? "Gym 1RM per månad" : "Gym 1RM över tid", series, { kind, interval: "month", zero: false });
  }

  function updateActivityControl() {
    const needsActivity = ["pulse-tempo", "distance-counts", "distance-histogram"].includes(chartSelect.value);
    activityControl.hidden = !needsActivity;
  }

  function render() {
    if (!data) return;
    const range = currentRange();
    if (!range.start || !range.end || range.start > range.end) {
      showMessage("Välj ett giltigt datumintervall.", true);
      return;
    }
    const interval = intervalSelect.value;
    const activity = activitySelect.value;
    updateActivityControl();
    switch (chartSelect.value) {
      case "timeline": drawTimeline(); break;
      case "activity-counts": renderActivityCounts(range); break;
      case "pulse-tempo": renderPulseTempo(range, interval, activity); break;
      case "distance-counts": renderDistanceCounts(range, interval, activity); break;
      case "gym-running-counts": renderGymRunning(range, interval); break;
      case "walk-run-distance": renderWalkRunDistance(range, interval); break;
      case "distance-histogram": renderDistanceHistogram(range, activity); break;
      case "blood-pressure": renderBloodPressure(range, interval); break;
      case "weight-fat": renderWeightFat(range, interval); break;
      case "gym-1rm-monthly": renderGym1rm(range, interval, "bar"); break;
      case "gym-1rm-trend": renderGym1rm(range, interval, "line"); break;
      default: showMessage("Okänt diagram.", true);
    }
  }

  function populateActivityOptions() {
    const types = [...new Set(data.garmin.map((row) => row.type).filter(Boolean))].sort();
    activitySelect.replaceChildren();
    for (const type of types) {
      const option = document.createElement("option");
      option.value = type;
      option.textContent = type;
      activitySelect.appendChild(option);
    }
    if (types.includes("running")) activitySelect.value = "running";
  }

  function sourceSummary() {
    const entries = ["apple", "garmin", "gym"].map((key) => {
      const source = data.sources[key];
      if (!source || !source.rows) return `${key}: saknas`;
      return `${key}: ${source.min}–${source.max}`;
    });
    $("source-summary").textContent = entries.join(" · ");
  }

  async function start() {
    try {
      const response = await fetch(new URL("./daniels_health_mobile.json", window.location.href), { cache: "no-cache" });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      data = await response.json();
      if (data.schemaVersion !== 1) throw new Error("Unsupported data format");
      const today = new Date();
      const defaultEnd = isoDate(today);
      const defaultStart = `${today.getUTCFullYear() - 3}-01-01`;
      startInput.value = defaultStart;
      endInput.value = defaultEnd;
      populateActivityOptions();
      sourceSummary();
      render();
    } catch (error) {
      showMessage(`Diagramdata kunde inte läsas in: ${error.message}`, true);
    }
  }

  for (const control of [chartSelect, startInput, endInput, intervalSelect, activitySelect]) {
    control.addEventListener("change", render);
  }
  chartSelect.addEventListener("change", updateActivityControl);
  start();
})();
