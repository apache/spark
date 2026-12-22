/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/* global $, d3, dagreD3, graphlibDot, uiRoot, appBasePath, sorttable, showToast */

var PlanVizConstants = {
  svgMarginX: 16,
  svgMarginY: 16,
  zoomMin: 0.1,
  zoomMax: 16,
  zoomStep: 1.25
};

// Track selected node for re-rendering the detail panel on checkbox toggle
var selectedNodeId = null;
var cachedNodeDetails = null;

// d3.zoom behavior for the current SVG; reinitialized on each (re)render.
var planVizZoom = null;

// Current dagre graph; kept so node search can re-iterate names without re-parsing dot.
var currentPlanGraph = null;

// Node search state. matches[] is in DOM (top-down) order, index is the active match.
var planVizSearchState = { query: "", matches: [], index: -1 };
var planVizSearchDebounceTimer = null;

// Active visualization mode selected for this page, and the mode last rendered into the SVG.
// Kept in memory rather than re-reading localStorage so changes in other tabs do not affect
// this page, and mode clicks while collapsed can defer rendering until the section expands.
var currentPlanVizMode = null;
var renderedPlanVizMode = null;

function safeStorageGet(key) {
  try {
    return window.localStorage.getItem(key);
  } catch (_ignored_e) {
    return null;
  }
}

function safeStorageSet(key, value) {
  try {
    window.localStorage.setItem(key, value);
  } catch (_ignored_e) {
    // Ignore blocked or full storage; in-memory controls keep working.
  }
}

function shouldRenderPlanViz() {
  return planVizContainer().selectAll("svg").empty();
}

function renderPlanViz(mode) {
  mode = mode || currentPlanVizMode || getPlanVizMode();
  currentPlanVizMode = mode;
  renderedPlanVizMode = mode;
  var classic = mode === "classic";
  if (planVizSearchDebounceTimer) {
    clearTimeout(planVizSearchDebounceTimer);
    planVizSearchDebounceTimer = null;
  }
  applyPlanVizModeUI(mode);

  var container = planVizContainer();
  if (typeof bootstrap !== "undefined" && bootstrap.Tooltip) {
    container.selectAll("svg [data-bs-toggle='tooltip']").each(function () {
      var inst = bootstrap.Tooltip.getInstance(this);
      if (inst) inst.dispose();
    });
  }
  container.selectAll("svg").remove();

  var svg = container.append("svg");
  svg.classed("plan-viz-classic", classic);
  if (!classic) {
    svg.attr("width", "100%").attr("height", "70vh");
  }
  // Keep zoom-layer in all modes so downloadPlanBlob's SVG export handles them uniformly.
  var zoomLayer = svg.append("g").attr("class", "zoom-layer");
  var graph = zoomLayer.append("g");

  var dot = d3.select("#plan-viz-metadata").select(".dot-file").text().trim();
  var g = graphlibDot.read(dot);
  currentPlanGraph = g;
  planVizZoom = null;

  var nodeDetails = getNodeDetails();
  applyModeNodeLabels(g, mode, nodeDetails);
  preprocessGraphLayout(g, classic);

  var renderer = new dagreD3.render();
  var clusterMinWidths = measureClusterLabelWidths(g, svg);
  var savedNodeWidths = new Map();
  if (clusterMinWidths.size > 0) {
    var origCreateNodes = renderer.createNodes();
    renderer.createNodes(function () {
      var nodesSelection = origCreateNodes.apply(this, arguments);
      savedNodeWidths = reserveClusterLabelWidths(g, clusterMinWidths);
      return nodesSelection;
    });
    var origCreateEdgePaths = renderer.createEdgePaths();
    renderer.createEdgePaths(function () {
      restoreNodeWidths(g, savedNodeWidths);
      return origCreateEdgePaths.apply(this, arguments);
    });
  }
  renderer(graph, g);

  // Round corners on rectangles
  svg
    .selectAll("rect")
    .attr("rx", "5")
    .attr("ry", "5");

  setupLayoutForSparkPlanCluster(g, svg);
  setupSelectionForSparkPlanNode(g, !classic, nodeDetails);
  setupTooltipForSparkPlanNode(g);
  resizeSvg(svg);
  if (classic) {
    var viewBox = svg.attr("viewBox").split(" ");
    svg.attr("width", viewBox[2]).attr("height", viewBox[3]);
  } else {
    setupZoomAndPan(svg, zoomLayer);
    reapplyPlanVizSearch();
  }
}

/* -------------------- *
 * | Helper functions | *
 * -------------------- */

function planVizContainer() { return d3.select("#plan-viz-graph"); }

/*
 * Annotate SparkPlan nodes and clusters for lazy Bootstrap tooltip initialization by
 * initialize-tooltips.js on hover. Active instances are disposed before SVG removal in
 * renderPlanViz() so Bootstrap's internal Data Map does not retain detached SVG subtrees.
 */
function setupTooltipForSparkPlanNode(g) {
  g.nodes().forEach(function (v) {
    var node = g.node(v);
    if (!node || !node.id || !node.tooltip) return;
    var el = document.getElementById(node.id);
    if (el) {
      el.setAttribute("data-bs-toggle", "tooltip");
      el.setAttribute("data-bs-placement", "top");
      el.setAttribute("title", node.tooltip);
    }
  });
}

/*
 * Measure each cluster's rendered label width (+ 20px padding) inside `svg` so CSS rules
 * (including `svg.plan-viz-classic`) match the final render. Returns Map<clusterId, minWidth>.
 */
function measureClusterLabelWidths(g, svg) {
  var widths = new Map();
  var probeGroup = svg.append("g")
    .attr("class", "cluster")
    .style("visibility", "hidden");
  var labelGroup = probeGroup.append("g").attr("class", "label");
  var probes = [];

  g.nodes().forEach(function (v) {
    var node = g.node(v);
    if (!node || !node.isCluster || !node.label) return;
    var text = labelGroup.append("g").append("text");
    String(node.label).split("\n").forEach(function (line) {
      text.append("tspan")
        .attr("xml:space", "preserve")
        .attr("dy", "1em")
        .attr("x", "1")
        .text(line);
    });
    probes.push({ v: v, el: text.node() });
  });

  probes.forEach(function (p) {
    try {
      if (p.el && typeof p.el.getBBox === "function") {
        var bbox = p.el.getBBox();
        if (bbox && bbox.width > 0) {
          widths.set(p.v, bbox.width + 20);
        }
      }
    } catch (_ignored_e) {
      // Ignore measurement errors in environments without SVG layout (e.g. jsdom).
    }
  });

  probeGroup.remove();
  return widths;
}

/*
 * Temporarily widen one representative child of each cluster whose label exceeds its children's
 * width so dagre.layout() reserves horizontal room for the label without colliding with sibling
 * clusters. The rendered <rect> keeps its true visual width and restoreNodeWidths() restores
 * node.width before edge intersections are computed.
 */
function reserveClusterLabelWidths(g, clusterMinWidths) {
  var savedWidths = new Map();
  clusterMinWidths.forEach(function (minWidth, clusterV) {
    var children = (g.children(clusterV) || []).filter(function (childV) {
      var childNode = g.node(childV);
      return childNode && !childNode.isCluster;
    });
    if (children.length === 0) return;

    var childSet = new Set(children);
    var maxChildWidth = 0;
    var widestChild = null;
    var rootChild = null;
    children.forEach(function (childV) {
      var w = g.node(childV).width || 0;
      if (w > maxChildWidth) {
        maxChildWidth = w;
        widestChild = childV;
      }
      var hasInternalOutEdge = typeof g.outEdges === "function" &&
        (g.outEdges(childV) || []).some(function (e) { return childSet.has(e.w); });
      if (!hasInternalOutEdge &&
          (rootChild === null || w > (g.node(rootChild).width || 0))) {
        rootChild = childV;
      }
    });

    var targetId = rootChild !== null ? rootChild : widestChild;
    if (targetId !== null && minWidth > maxChildWidth) {
      var target = g.node(targetId);
      savedWidths.set(targetId, target.width);
      target.width = minWidth;
    }
  });
  return savedWidths;
}

function restoreNodeWidths(g, savedWidths) {
  savedWidths.forEach(function (origWidth, v) {
    var node = g.node(v);
    if (node) node.width = origWidth;
  });
}

/*
 * Set up the layout for SparkPlan clusters.
 * Positions each cluster label at the top-right corner and expands the cluster vertically when a
 * multi-line label would overlap its topmost child (and horizontally as a fallback if dagre layout
 * did not already reserve the label width). Reads child tops from rendered SVG <rect> elements
 * because dagre-d3 strips node.height after layout, avoiding DOM layout reflows.
 */
function setupLayoutForSparkPlanCluster(g, svg) {
  g.nodes().forEach(function (v) {
    var node = g.node(v);
    if (!node.isCluster) return;
    var cluster = svg.select("#" + node.id);
    var labelGroup = cluster.select(".label");
    var rect = cluster.select("rect");
    if (labelGroup.empty() || rect.empty()) return;

    var bbox = labelGroup.node().getBBox();
    var x = parseFloat(rect.attr("x"));
    var y = parseFloat(rect.attr("y"));
    var oldWidth = parseFloat(rect.attr("width"));
    var height = parseFloat(rect.attr("height"));

    // Grow upward when a multi-line label would overlap the topmost child node.
    var firstChildTop = (g.children(v) || []).reduce(function (minTop, childId) {
      var child = g.node(childId);
      var childRect = child && svg.select("#" + child.id + " rect");
      return (childRect && !childRect.empty())
        ? Math.min(minTop, child.y + parseFloat(childRect.attr("y")))
        : minTop;
    }, Infinity);
    var extraTop = isFinite(firstChildTop)
      ? Math.max(0, (bbox.height + 16) - (firstChildTop - (node.y + y)))
      : 0;
    if (extraTop > 0) {
      y -= extraTop;
      height += extraTop;
      rect.attr("y", y).attr("height", height);
    }

    // Fallback horizontal expansion if the cluster is still narrower than its label.
    var newWidth = Math.max(oldWidth, bbox.width + 20);
    if (newWidth > oldWidth) {
      x -= (newWidth - oldWidth) / 2;
      rect.attr("x", x).attr("width", newWidth);
    }

    labelGroup.select("g")
      .attr("text-anchor", "end")
      .attr("transform", "translate(" + (x + newWidth - 10) + "," + (y + 5) + ")");
  });
}

/*
 * Helper function to pre-process the graph layout.
 * This step is necessary for certain styles that affect the positioning
 * and sizes of graph elements, e.g. padding, font style, shape.
 */
function preprocessGraphLayout(g, classic) {
  g.graph().ranksep = classic ? "70" : "35";
  g.graph().nodesep = classic ? "50" : "15";
  g.nodes().forEach(function (v) {
    const node = g.node(v);
    node.padding = classic ? "5" : "3";
    if (node.isCluster) {
      node.clusterLabelPos = "top";
    }
  });
  // Curve the edges and preserve row-count labels from DOT in non-classic modes
  g.edges().forEach(function (edge) {
    var edgeObj = g.edge(edge);
    g.setEdge(edge.v, edge.w, {
      curve: d3.curveBasis,
      label: classic ? "" : (edgeObj.label || ""),
      style: "fill: none",
      labelStyle: "font-size: 10px;"
    });
  });
}

/*
 * Helper function to compute the SVG viewBox so that all elements fit.
 * The SVG element itself uses CSS sizing (width: 100%, height: 70vh),
 * so we only set the viewBox here; pan/zoom is applied to the inner zoom-layer.
 * This assumes that all outermost elements are clusters (rectangles).
 */
function resizeSvg(svg) {
  var allClusters = svg.selectAll("g rect").nodes();
  var startX = -PlanVizConstants.svgMarginX +
    toFloat(d3.min(allClusters, function(e) {
      return getAbsolutePosition(d3.select(e)).x;
    }));
  var startY = -PlanVizConstants.svgMarginY +
    toFloat(d3.min(allClusters, function(e) {
      return getAbsolutePosition(d3.select(e)).y;
    }));
  var endX = PlanVizConstants.svgMarginX +
    toFloat(d3.max(allClusters, function(e) {
      var t = d3.select(e);
      return getAbsolutePosition(t).x + toFloat(t.attr("width"));
    }));
  var endY = PlanVizConstants.svgMarginY +
    toFloat(d3.max(allClusters, function(e) {
      var t = d3.select(e);
      return getAbsolutePosition(t).y + toFloat(t.attr("height"));
    }));
  var width = endX - startX;
  var height = endY - startY;
  svg.attr("viewBox", startX + " " + startY + " " + width + " " + height);
}

/* Helper function to convert attributes to numeric values. */
function toFloat(f) {
  if (f) {
    return parseFloat(f.toString().replace(/px$/, ""));
  } else {
    return f;
  }
}

/*
 * Helper function to compute the absolute position of the specified element in our graph.
 */
function getAbsolutePosition(d3selection) {
  if (d3selection.empty()) {
    throw "Attempted to get absolute position of an empty selection.";
  }
  var obj = d3selection;
  var _x = toFloat(obj.attr("x")) || 0;
  var _y = toFloat(obj.attr("y")) || 0;
  while (!obj.empty()) {
    var transformText = obj.attr("transform");
    if (transformText) {
      var translate = transformText.substring("translate(".length, transformText.length - 1).split(",")
      _x += toFloat(translate[0]);
      _y += toFloat(translate[1]);
    }
    // Climb upwards to find how our parents are translated
    obj = d3.select(obj.node().parentNode);
    // Stop when we've reached the graph container itself
    if (obj.node() === planVizContainer().node()) {
      break;
    }
  }
  return { x: _x, y: _y };
}

/*
 * Wire #stageId-and-taskId-checkbox and restore its saved state from localStorage.
 */
function postprocessForAdditionalMetrics() {
  var checkboxNode = $("#stageId-and-taskId-checkbox");
  // Idempotent: replace any existing listener instead of stacking another one.
  checkboxNode.off("click.planViz").on("click.planViz", function() {
    onClickAdditionalMetricsCheckbox($(this));
  });
  var isChecked = safeStorageGet("stageId-and-taskId-checked") === "true";
  checkboxNode.prop("checked", isChecked);
}

/*
 * Helper function which defines the action on click the checkbox.
 */
function onClickAdditionalMetricsCheckbox(checkboxNode) {
  safeStorageSet("stageId-and-taskId-checked", checkboxNode.prop("checked"));
  // Re-render the detail panel to update stage/task column visibility
  if (selectedNodeId && cachedNodeDetails) {
    updateDetailsPanel(selectedNodeId, cachedNodeDetails);
  }
  // Re-render graph nodes when this page is rendering metrics inline (detailed or classic mode).
  if (renderedPlanVizMode && renderedPlanVizMode !== "compact") {
    renderPlanViz(renderedPlanVizMode);
  }
}

function togglePlanViz() { // eslint-disable-line no-unused-vars
  const arrow = d3.select("#plan-viz-graph-arrow");
  arrow.each(function () {
    $(this).toggleClass("arrow-open").toggleClass("arrow-closed")
  });
  if (arrow.classed("arrow-open")) {
    d3.select("#plan-viz-content").style("display", "flex");
    if (currentPlanVizMode && currentPlanVizMode !== renderedPlanVizMode) {
      renderPlanViz(currentPlanVizMode);
    }
  } else {
    d3.select("#plan-viz-content").style("display", "none");
  }
}

/*
 * Parse the node details JSON from the hidden metadata div.
 */
function getNodeDetails() {
  var detailsText = d3.select("#plan-viz-metadata .node-details").text().trim();
  try {
    return JSON.parse(detailsText);
  } catch (e) {
    return {};
  }
}

/*
 * Format a metric value for display in the detail panel.
 * Renders "total (min, med, max ...)\nTOTAL (MIN, MED, MAX (...))" (size, timing, nsTiming) and
 * "(min, med, max ...):\n(MIN, MED, MAX (...))" (average) as a structured sub-table, and returns
 * a single-line value, such as a sum, as is. The header line, not the metric type, tells the two
 * apart, since a V2 custom metric, such as a Python data source metric, has its own type.
 */
function formatMetricValue(val, showStageTask) {
  var lines = val.split("\n");
  if (lines.length < 2) return val;

  // Multi-line: header line + data line
  var dataLine = lines[1].trim();
  var hasTotal = lines[0].indexOf("total ") === 0;

  // Parse data: "TOTAL (MIN, MED, MAX (stage X: task Y))" or "(MIN, MED, MAX (...))"
  var total = null, min, med, maxVal, stageId = "", taskId = "";
  if (hasTotal) {
    // Split "7.5 KiB (240.0 B, 240.0 B, 240.0 B (stage 3.0: task 36))"
    var idx = dataLine.indexOf("(");
    if (idx < 0) return val;
    total = dataLine.substring(0, idx).trim();
    dataLine = dataLine.substring(idx);
  }
  // Now dataLine is "(MIN, MED, MAX ...)" — strip outer parens
  var inner = dataLine.replace(/^\(/, "").replace(/\)$/, "");
  // Split by ", " outside the parenthesized stage/task. A thousands separator in an average
  // metric's value has no space after it.
  var parts = [];
  var depth = 0, start = 0;
  for (var i = 0; i < inner.length; i++) {
    if (inner[i] === "(") depth++;
    else if (inner[i] === ")") depth--;
    else if (inner[i] === "," && inner[i + 1] === " " && depth === 0) {
      parts.push(inner.substring(start, i).trim());
      start = i + 1;
    }
  }
  parts.push(inner.substring(start).trim());

  min = parts[0] || "";
  med = parts[1] || "";
  // Max may contain "(stage X: task Y)"
  var maxPart = parts[2] || "";
  var stageMatch = maxPart.match(/^(.+?)\s*\(stage\s+(.+?):\s*task\s+(.+)\)$/);
  if (stageMatch) {
    maxVal = stageMatch[1];
    stageId = stageMatch[2];
    taskId = stageMatch[3];
  } else {
    maxVal = maxPart;
  }

  return buildStatTable(total, min, med, maxVal,
    stageId, taskId, showStageTask);
}

function buildStatTable(total, min, med, maxVal,
  stageId, taskId, showStageTask) {
  var h = '<table class="table table-sm table-bordered mb-0"><thead><tr>';
  if (total !== null) h += "<th>Total</th>";
  h += "<th>Min</th><th>Med</th><th>Max</th>";
  if (showStageTask) h += "<th>Stage</th><th>Task</th>";
  h += "</tr></thead><tbody><tr>";
  if (total !== null) h += "<td>" + total + "</td>";
  h += "<td>" + min + "</td><td>" + med +
    "</td><td>" + maxVal + "</td>";
  if (showStageTask) {
    h += "<td>" + stageLink(stageId) + "</td><td>" + taskId + "</td>";
  }
  h += "</tr></tbody></table>";
  return h;
}

function stageLink(stageId) {
  if (!stageId) return "";
  var parts = stageId.split(".");
  var id = parts[0];
  var attempt = parts.length > 1 ? parts[1] : "0";
  var url = uiRoot + appBasePath + "/stages/stage/?id=" + id + "&attempt=" + attempt;
  return '<a href="' + url + '">' + stageId + '</a>';
}

/*
 * Update the detail side panel with the selected node's information.
 */
function updateDetailsPanel(nodeId, nodeDetails) {
  var titleEl = document.getElementById("plan-viz-details-title");
  var bodyEl = document.getElementById("plan-viz-details-body");
  if (!titleEl || !bodyEl) return;

  showDetailsPanel();

  selectedNodeId = nodeId;
  cachedNodeDetails = nodeDetails;

  var details = nodeDetails[nodeId];
  if (!details) {
    titleEl.textContent = "Details";
    bodyEl.innerHTML = '<p class="text-muted mb-0">No details available</p>';
    return;
  }

  titleEl.textContent = details.name;

  // Show node description as a tooltip on the title
  var existingDesc = document.getElementById("plan-viz-details-desc");
  if (existingDesc) existingDesc.remove();
  if (details.desc) {
    titleEl.setAttribute("data-bs-toggle", "tooltip");
    titleEl.setAttribute("title", details.desc);
    var existing = bootstrap.Tooltip.getInstance(titleEl);
    if (existing) existing.dispose();
    new bootstrap.Tooltip(titleEl, {container: "body"});
  } else {
    titleEl.removeAttribute("data-bs-toggle");
    titleEl.removeAttribute("title");
  }

  var showStageTask = document.getElementById("stageId-and-taskId-checkbox")
    && document.getElementById("stageId-and-taskId-checkbox").checked;

  var totalMetrics = (details.metrics ? details.metrics.length : 0) +
    (details.children || []).reduce(function (sum, childId) {
      var child = nodeDetails[childId];
      return sum + (child && child.metrics ? child.metrics.length : 0);
    }, 0);

  var html = "";
  // Add search box when there are many metrics
  if (totalMetrics > 5) {
    html += '<input type="text" id="metric-search" class="form-control form-control-sm mb-2" ' +
      'placeholder="Filter metrics...">';
  }
  if (details.metrics && details.metrics.length > 0) {
    html += buildMetricsTable(details.metrics, showStageTask, true);
  } else if (!details.children) {
    html += '<p class="text-muted mb-0">No metrics</p>';
  }

  // For clusters, show child node metrics
  if (details.children && details.children.length > 0) {
    details.children.forEach(function (childId) {
      var child = nodeDetails[childId];
      if (child) {
        html += '<h6 class="mt-2 mb-1 fw-bold">' + htmlEscape(child.name) + '</h6>';
        if (child.metrics && child.metrics.length > 0) {
          html += buildMetricsTable(child.metrics, showStageTask, true);
        } else {
          html += '<p class="text-muted mb-0">No metrics</p>';
        }
      }
    });
  }
  bodyEl.innerHTML = html;

  // Initialize sorttable on dynamically injected metrics tables
  if (typeof sorttable !== "undefined") {
    bodyEl.querySelectorAll("table.sortable").forEach(function (table) {
      sorttable.makeSortable(table);
    });
  }

  // Wire up metric search/filter
  var searchBox = document.getElementById("metric-search");
  if (searchBox) {
    searchBox.addEventListener("input", function () {
      filterMetricRows(bodyEl, this.value);
    });
  }
}

function filterMetricRows(container, query) {
  var q = query.toLowerCase();
  container.querySelectorAll("table.sortable > tbody > tr").forEach(function (row) {
    var metricName = row.cells[0] ? row.cells[0].textContent.toLowerCase() : "";
    row.style.display = metricName.indexOf(q) >= 0 ? "" : "none";
  });
}

function htmlEscape(str) {
  return str.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
}

/*
 * Build an HTML metrics table from a metrics array.
 */
function buildMetricsTable(metrics, showStageTask, enableSort) {
  var cls = "table table-sm table-bordered mb-0" + (enableSort ? " sortable" : "");
  var html = '<table class="' + cls + '">';
  html += "<thead><tr><th>Metric</th><th>Value</th></tr></thead><tbody>";
  metrics.forEach(function (m) {
    var name = htmlEscape(m.name);
    var val = htmlEscape(m.value);
    html += "<tr><td>" + name + "</td><td>" +
      formatMetricValue(val, showStageTask) + "</td></tr>";
  });
  html += "</tbody></table>";
  return html;
}

/*
 * Light up the selected node and its linked nodes and edges.
 * Also updates the detail side panel with the selected node's metrics.
 */
function setupSelectionForSparkPlanNode(g, openDetailsPanel, nodeDetails) {
  const linkedNodes = new Map();
  const linkedEdges = new Map();
  if (openDetailsPanel && !nodeDetails) {
    nodeDetails = getNodeDetails();
  }

  g.edges().forEach(function (e) {
    const edge = g.edge(e);
    const from = g.node(e.v);
    const to = g.node(e.w);
    collectLinks(linkedNodes, from.id, to.id);
    collectLinks(linkedNodes, to.id, from.id);
    collectLinks(linkedEdges, from.id, edge.arrowheadId);
    collectLinks(linkedEdges, to.id, edge.arrowheadId);
  });

  linkedNodes.forEach((linkedNodes, selectNode) => {
    d3.select("#" + selectNode).on("click", (event) => {
      event.stopPropagation();
      planVizContainer().selectAll(".selected").classed("selected", false);
      planVizContainer().selectAll(".linked").classed("linked", false);
      d3.select("#" + selectNode + " rect").classed("selected", true);
      linkedNodes.forEach((linkedNode) => {
        d3.select("#" + linkedNode + " rect").classed("linked", true);
      });
      linkedEdges.get(selectNode).forEach((linkedEdge) => {
        const arrowHead = d3.select("#" + linkedEdge + " path");
        arrowHead.classed("linked", true);
        const arrowShaft = $(arrowHead.node()).parents("g.edgePath").children("path");
        arrowShaft.addClass("linked");
      });
      if (openDetailsPanel) {
        updateDetailsPanel(selectNode, nodeDetails);
      }
    });
  });

  if (!openDetailsPanel) return;

  // Add click handlers for clusters (WholeStageCodegen groups)
  planVizContainer().selectAll("g.cluster").each(function() {
    const clusterId = d3.select(this).attr("id");
    if (clusterId && nodeDetails[clusterId]) {
      d3.select(this).on("click", (event) => {
        // Skip if click was on a child node
        if (event.target.closest("g.node")) return;
        event.stopPropagation();
        planVizContainer().selectAll(".selected").classed("selected", false);
        planVizContainer().selectAll(".linked").classed("linked", false);
        d3.select(this).select(":scope > rect").classed("selected", true);
        updateDetailsPanel(clusterId, nodeDetails);
      });
    }
  });
}

function collectLinks(map, key, value) {
  if (!map.has(key)) {
    map.set(key, new Set());
  }
  map.get(key).add(value);
}

function downloadPlanBlob(b, ext) {
  const link = document.createElement("a");
  link.href = URL.createObjectURL(b);
  link.download = `plan.${ext}`;
  link.click();
}

document.getElementById("plan-viz-download-btn").addEventListener("click", async function () {
  const format = document.getElementById("plan-viz-format-select").value;
  let blob;
  if (format === "svg") {
    // If a mode switch was deferred while collapsed, expand and render it before exporting so
    // the downloaded SVG matches the currently selected mode with valid layout measurements.
    if (currentPlanVizMode && currentPlanVizMode !== renderedPlanVizMode) {
      if (isPlanVizCollapsed()) {
        togglePlanViz();
      } else {
        renderPlanViz(currentPlanVizMode);
      }
    }
    const svgSelection = planVizContainer().select("svg");
    if (svgSelection.empty()) return;
    const svg = svgSelection.node().cloneNode(true);
    let css = "";
    try {
      css = await fetch(uiRoot + "/static/sql/spark-sql-viz.css").then((resp) => resp.text());
    } catch (e) {
      console.error("Failed to fetch CSS for SVG download", e);
    }
    d3.select(svg).insert("style", ":first-child").text(css);
    // Reset any pan/zoom transform on the cloned SVG so the exported file
    // shows the natural plan, independent of the user's current view state.
    d3.select(svg).select("g.zoom-layer").attr("transform", null);
    // Make the standalone SVG self-sized using the viewBox dimensions so
    // external viewers render at the natural plan size.
    const viewBox = (svg.getAttribute("viewBox") || "").split(/\s+/).map(parseFloat);
    if (viewBox.length === 4 && viewBox.every((v) => !isNaN(v))) {
      svg.setAttribute("width", String(viewBox[2]));
      svg.setAttribute("height", String(viewBox[3]));
    }
    const svgData = new XMLSerializer().serializeToString(svg);
    blob = new Blob([svgData], { type: "image/svg+xml" });
  } else if (format === "dot") {
    const dot = d3.select("#plan-viz-metadata .dot-file").text().trim();
    blob = new Blob([dot], { type: "text/plain" });
  } else if (format === "txt") {
    const txt = d3.select("#physical-plan-details pre").text().trim();
    blob = new Blob([txt], { type: "text/plain" });
  } else {
    return;
  }
  downloadPlanBlob(blob, format);
});

/* eslint-disable no-unused-vars */
function clickPhysicalPlanDetails() {
/* eslint-enable no-unused-vars */
  $('#physical-plan-details').toggle();
  $('#physical-plan-details-arrow').toggleClass('arrow-open').toggleClass('arrow-closed');
}

/* ---------------------- *
 * | Visualization mode  | *
 * ---------------------- */

/*
 * Supported plan visualization modes:
 * - compact:  compact DOT labels, fixed 70vh viewport with pan/zoom, search and side panel.
 * - detailed: compact viewport with structured metric tables inside leaf nodes.
 * - classic:  full operator names and plain-text metrics in nodes, full WholeStageCodegen
 *             duration labels, plain edges, and natural SVG sizing.
 */
var PLAN_VIZ_MODES = ["compact", "detailed", "classic"];

/*
 * Return the active visualization mode ("compact", "detailed", or "classic").
 * Preserves compatibility with Spark 4.2's "detailed-labels-checked" localStorage key.
 */
function getPlanVizMode() {
  var stored = safeStorageGet("plan-viz-mode");
  if (PLAN_VIZ_MODES.indexOf(stored) >= 0) {
    return stored;
  }
  if (safeStorageGet("detailed-labels-checked") === "true") {
    return "detailed";
  }
  return "compact";
}

function isPlanVizCollapsed() {
  var arrow = document.getElementById("plan-viz-graph-arrow");
  if (arrow && !arrow.classList.contains("arrow-open")) {
    return true;
  }
  var content = document.getElementById("plan-viz-content");
  return Boolean(content && content.style.display === "none");
}

function initPlanVizControls() {
  postprocessForAdditionalMetrics();
  currentPlanVizMode = getPlanVizMode();
  var group = document.getElementById("plan-viz-mode-group");
  if (!group) return;
  group.querySelectorAll("button[data-viz-mode]").forEach(function (btn) {
    btn.addEventListener("click", function () {
      var nextMode = btn.getAttribute("data-viz-mode");
      if (PLAN_VIZ_MODES.indexOf(nextMode) < 0 || nextMode === currentPlanVizMode) {
        return;
      }
      currentPlanVizMode = nextMode;
      safeStorageSet("plan-viz-mode", nextMode);
      if (isPlanVizCollapsed()) {
        updatePlanVizModeButtons(nextMode);
      } else {
        renderPlanViz(nextMode);
      }
    });
  });
}

function updatePlanVizModeButtons(activeMode) {
  var group = document.getElementById("plan-viz-mode-group");
  if (!group) return;
  group.querySelectorAll("button[data-viz-mode]").forEach(function (btn) {
    var isActive = btn.getAttribute("data-viz-mode") === activeMode;
    btn.classList.toggle("active", isActive);
    btn.setAttribute("aria-pressed", String(isActive));
  });
}

function applyPlanVizModeUI(mode) {
  updatePlanVizModeButtons(mode);
  var content = document.getElementById("plan-viz-content");
  if (content) {
    content.setAttribute("data-viz-mode", mode);
  }
  if (mode === "classic") {
    var detailsCol = document.getElementById("plan-viz-details-col");
    var graphCol = document.getElementById("plan-viz-graph-col");
    if (detailsCol && graphCol) {
      detailsCol.classList.add("d-none");
      graphCol.classList.remove("col-8");
      graphCol.classList.add("col-12");
    }
    selectedNodeId = null;
  }
}

/*
 * Remove Spark's "(stageId: taskId)" header and "(stage X.Y: task Z)" suffix when stage/task
 * display is off, so dagre sizes each box to its actual visible text without affecting custom
 * V2 metric text such as "(staged tasks: 5)".
 */
function stripStageAndTaskMetrics(text) {
  return text.replace(
    /[ \t]*\((?:stageId:[ \t]*taskId|stage[ \t]+\d+(?:\.\d+)?:[ \t]*task[ \t]+\d+)\)/g, "");
}

/*
 * Format a leaf node label in the classic HTML style: bold full operator name followed by
 * plain-text metrics (or vertical padding when a node has no metrics, per SPARK-30684).
 */
function formatClassicNodeLabel(details, showStageTask) {
  var name = htmlEscape(details.name);
  var metrics = details.metrics || [];
  if (metrics.length === 0) {
    return "<br><b>" + name + "</b><br><br>";
  }
  var lines = metrics.map(function (m) {
    // Check ":" on the raw value so separator style stays consistent regardless of showStageTask.
    var sep = m.value.indexOf(":") >= 0 ? " " : ": ";
    var val = showStageTask ? m.value : stripStageAndTaskMetrics(m.value);
    return htmlEscape(m.name) + sep + htmlEscape(val).replace(/\n/g, "<br>");
  });
  return "<b>" + name + "</b><br><br>" + lines.join("<br>");
}

/*
 * Format a WholeStageCodegen cluster label in the classic plain-text style: full cluster name
 * and its pipeline duration metric when present.
 */
function formatClassicClusterLabel(details, showStageTask) {
  var duration = (details.metrics || []).find(function (m) {
    return m.name && m.name.indexOf("duration") === 0;
  });
  if (!duration) return details.name;
  var val = showStageTask ? duration.value : stripStageAndTaskMetrics(duration.value);
  return details.name + "\n" + duration.name + ": " + val;
}

/*
 * Populate node and cluster labels according to the active mode, reading from the same
 * node-details JSON used by the detail side panel (single source of truth).
 */
function applyModeNodeLabels(g, mode, nodeDetails) {
  if (mode === "compact") return;

  nodeDetails = nodeDetails || getNodeDetails();
  var checkbox = document.getElementById("stageId-and-taskId-checkbox");
  var showStageTask = checkbox
    ? checkbox.checked
    : safeStorageGet("stageId-and-taskId-checked") === "true";

  g.nodes().forEach(function (v) {
    var node = g.node(v);
    var details = nodeDetails[node.id];
    if (!details) return;
    if (node.isCluster) {
      if (mode === "classic") {
        node.label = formatClassicClusterLabel(details, showStageTask);
      }
    } else if (mode === "classic") {
      node.labelType = "html";
      node.label = formatClassicNodeLabel(details, showStageTask);
    } else if (details.metrics && details.metrics.length > 0) {
      var html = '<div style="padding:4px;text-align:left;font-size:10px;">';
      html += '<strong>' + htmlEscape(details.name) + '</strong>';
      html += buildMetricsTable(details.metrics, showStageTask, false);
      html += '</div>';
      node.labelType = "html";
      node.label = html;
    }
  });
}

/* ---------------------- *
 * | Zoom and pan        | *
 * ---------------------- */

/*
 * Wire d3-zoom to the SVG: apply transforms to the inner zoom-layer group,
 * fit the graph to the viewport on load, and bind toolbar/keyboard controls.
 */
function setupZoomAndPan(svg, zoomLayer) {
  var svgNode = svg.node();
  if (!svgNode || !zoomLayer || zoomLayer.empty()) return;

  planVizZoom = d3.zoom()
    .scaleExtent([PlanVizConstants.zoomMin, PlanVizConstants.zoomMax])
    .clickDistance(4)
    .filter(function (event) {
      // Suppress pan/zoom when the user interacts with HTML labels
      // (foreignObject) so text inside metrics tables remains selectable.
      // Also ignore right-click to leave the browser context menu intact.
      if (event.button === 2) return false;
      var target = event.target;
      while (target && target !== svgNode) {
        if (target.nodeName === "foreignObject") return false;
        target = target.parentNode;
      }
      return true;
    })
    .on("start", function () { svg.classed("grabbing", true); })
    .on("zoom", function (event) {
      zoomLayer.attr("transform", event.transform);
      updateZoomLevelLabel(event.transform.k);
    })
    .on("end", function () { svg.classed("grabbing", false); });

  svg.call(planVizZoom);

  // Initialize the toolbar label; the SVG's viewBox + xMidYMid meet already
  // provides the natural fit, and the zoom-layer has no transform, so no
  // explicit transform is required here.
  updateZoomLevelLabel(1);

  // Remove d3-zoom's wheel listener (which is registered as non-passive and
  // can block page scrolling) and replace it with a gated wrapper that only
  // forwards Ctrl/Cmd+wheel to d3, letting unmodified scrolls pass through.
  // "wheel.zoom" is d3-zoom's internal event namespace (stable since d3 v4).
  // The null-guard below protects against future d3 changes.
  var d3WheelHandler = svg.on("wheel.zoom");
  svg.on("wheel.zoom", null);
  svgNode.addEventListener("wheel", function (e) {
    if (e.ctrlKey || e.metaKey) {
      // Prevent the browser's native page zoom so only the DAG zooms.
      e.preventDefault();
      // Forward to d3-zoom's original handler for zoom behavior.
      // Note: trackpad pinch gestures fire as wheel events with ctrlKey=true,
      // so pinch-to-zoom still works as expected.
      if (d3WheelHandler) d3WheelHandler.call(this, e);
    } else {
      // Let the event propagate naturally for page scrolling and show hint
      showZoomHint();
    }
  }, {passive: false});
}

var zoomHintTimeout;
var zoomHintCooldown = false;
function showZoomHint() {
  if (zoomHintCooldown) return;
  var container = document.getElementById("plan-viz-graph");
  if (!container) return;
  var hint = document.getElementById("plan-viz-zoom-hint");
  if (!hint) {
    hint = document.createElement("div");
    hint.id = "plan-viz-zoom-hint";
    hint.className = "plan-viz-zoom-hint";
    var platform = navigator.platform || navigator.userAgent;
    var isMac = /Mac|iPhone|iPad/.test(platform);
    var isLinux = /Linux/.test(platform);
    var modKey = isMac ? "\u2318" : isLinux ? "Super" : "Ctrl";
    hint.textContent = modKey + " + scroll to zoom";
    container.appendChild(hint);
  }
  hint.classList.add("visible");
  zoomHintCooldown = true;
  clearTimeout(zoomHintTimeout);
  zoomHintTimeout = setTimeout(function () {
    hint.classList.remove("visible");
    setTimeout(function () { zoomHintCooldown = false; }, 3000);
  }, 1000);
}

function updateZoomLevelLabel(scale) {
  var el = document.getElementById("plan-viz-zoom-level");
  if (el) el.textContent = Math.round(scale * 100) + "%";
}

function planVizZoomBy(factor) {
  var svg = planVizContainer().select("svg");
  if (!svg.empty() && planVizZoom) {
    svg.transition().duration(150).call(planVizZoom.scaleBy, factor);
  }
}

function planVizZoomReset() {
  var svg = planVizContainer().select("svg");
  if (!svg.empty() && planVizZoom) {
    svg.transition().duration(150).call(planVizZoom.transform, d3.zoomIdentity);
  }
}

/* ---------------------- *
 * | Node search         | *
 * ---------------------- */

/*
 * Wire the search toolbar (toggle, input, navigation, close) and the global
 * `/` shortcut. Idempotent: subsequent calls do nothing.
 */
function setupPlanVizSearch() {
  var toggle = document.getElementById("plan-viz-search-toggle");
  var input = document.getElementById("plan-viz-search-input");
  var prevBtn = document.getElementById("plan-viz-search-prev");
  var nextBtn = document.getElementById("plan-viz-search-next");
  var closeBtn = document.getElementById("plan-viz-search-close");
  if (!toggle || !input || !prevBtn || !nextBtn || !closeBtn) return;
  if (toggle.dataset.searchWired === "true") return;
  toggle.dataset.searchWired = "true";

  toggle.addEventListener("click", function () {
    expandPlanVizSearch();
  });
  closeBtn.addEventListener("click", function () {
    collapsePlanVizSearch();
  });

  input.addEventListener("input", function () {
    planVizSearchState.query = (input.value || "").trim();
    if (planVizSearchDebounceTimer) clearTimeout(planVizSearchDebounceTimer);
    planVizSearchDebounceTimer = setTimeout(function () {
      planVizSearchDebounceTimer = null;
      runPlanVizSearch(input.value, true);
    }, 80);
  });

  input.addEventListener("keydown", function (event) {
    if (event.key === "Enter") {
      event.preventDefault();
      planVizSearchGoTo(event.shiftKey ? -1 : 1);
    } else if (event.key === "Escape") {
      event.preventDefault();
      collapsePlanVizSearch();
    }
  });

  prevBtn.addEventListener("click", function () { planVizSearchGoTo(-1); });
  nextBtn.addEventListener("click", function () { planVizSearchGoTo(1); });

  document.addEventListener("keydown", function (event) {
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    if (event.key !== "/" || renderedPlanVizMode === "classic") return;
    var tag = event.target && event.target.tagName;
    if (tag === "INPUT" || tag === "TEXTAREA" || event.target.isContentEditable) {
      return;
    }
    var graphEl = document.getElementById("plan-viz-graph");
    if (!graphEl || !graphEl.matches(":hover")) return;
    event.preventDefault();
    expandPlanVizSearch();
  });
}

function expandPlanVizSearch() {
  var collapsed = document.getElementById("plan-viz-search-collapsed");
  var expanded = document.getElementById("plan-viz-search-expanded");
  var input = document.getElementById("plan-viz-search-input");
  if (!collapsed || !expanded || !input) return;
  collapsed.classList.add("d-none");
  expanded.classList.remove("d-none");
  input.value = planVizSearchState.query;
  input.focus();
  input.select();
}

function collapsePlanVizSearch() {
  if (planVizSearchDebounceTimer) {
    clearTimeout(planVizSearchDebounceTimer);
    planVizSearchDebounceTimer = null;
  }
  var collapsed = document.getElementById("plan-viz-search-collapsed");
  var expanded = document.getElementById("plan-viz-search-expanded");
  var input = document.getElementById("plan-viz-search-input");
  clearPlanVizSearchHighlights();
  planVizSearchState.query = "";
  planVizSearchState.matches = [];
  planVizSearchState.index = -1;
  updatePlanVizSearchCount();
  if (input) input.value = "";
  if (collapsed) collapsed.classList.remove("d-none");
  if (expanded) expanded.classList.add("d-none");
}

/*
 * Recompute matches against the current query, update DOM classes, and zoom
 * to the first match. When `zoomToFirst` is false (e.g. re-applying after a
 * detailed-mode rerender), the viewport is left untouched.
 */
function runPlanVizSearch(rawQuery, zoomToFirst) {
  if (renderedPlanVizMode === "classic") return;
  var query = (rawQuery || "").trim();
  planVizSearchState.query = query;
  planVizSearchState.matches = [];
  planVizSearchState.index = -1;

  clearPlanVizSearchHighlights();

  if (query === "" || !currentPlanGraph) {
    updatePlanVizSearchCount();
    return;
  }

  var lower = query.toLowerCase();
  var nodeDetails = getNodeDetails();
  var matchedDomIds = Object.create(null);
  var ancestorsOfMatch = Object.create(null);

  currentPlanGraph.nodes().forEach(function (v) {
    var node = currentPlanGraph.node(v);
    if (!node) return;
    var domId = node.id || (node.isCluster ? v : "node" + v);
    var displayName;
    if (nodeDetails[domId] && nodeDetails[domId].name) {
      displayName = String(nodeDetails[domId].name);
    } else {
      displayName = String(node.label || "");
    }
    if (displayName.toLowerCase().indexOf(lower) >= 0) {
      matchedDomIds[domId] = true;
      // Walk up the compound-graph hierarchy so we don't dim a cluster that
      // contains a match (which would visually hide the matched child).
      var parent = currentPlanGraph.parent(v);
      while (parent) {
        var parentNode = currentPlanGraph.node(parent);
        var parentDomId = (parentNode && parentNode.id) || parent;
        ancestorsOfMatch[parentDomId] = true;
        parent = currentPlanGraph.parent(parent);
      }
    }
  });

  var svg = planVizContainer().select("svg");
  var nodeEls = svg.selectAll("g.node, g.cluster").nodes();
  var orderedMatches = [];
  var anyMatch = false;
  Object.keys(matchedDomIds).forEach(function () { anyMatch = true; });
  nodeEls.forEach(function (el) {
    if (matchedDomIds[el.id]) {
      orderedMatches.push(el.id);
      var rect = el.querySelector(":scope > rect");
      if (rect) rect.classList.add("search-match");
      if (el.classList.contains("cluster")) el.classList.add("search-match");
    } else if (anyMatch && !ancestorsOfMatch[el.id]) {
      // Only dim when at least one match exists; otherwise leave the plan
      // fully visible so the user can adjust their query without obscuring
      // context (matches familiar find-in-page UX).
      el.classList.add("search-dimmed");
    }
  });

  planVizSearchState.matches = orderedMatches;
  if (orderedMatches.length > 0) {
    planVizSearchState.index = 0;
    markActiveMatch(orderedMatches[0]);
    if (zoomToFirst) zoomToNode(orderedMatches[0]);
  }
  updatePlanVizSearchCount();
}

function planVizSearchGoTo(delta) {
  var matches = planVizSearchState.matches;
  if (matches.length === 0) return;
  var idx = (planVizSearchState.index + delta + matches.length) % matches.length;
  planVizSearchState.index = idx;
  markActiveMatch(matches[idx]);
  zoomToNode(matches[idx]);
  updatePlanVizSearchCount();
}

function markActiveMatch(domId) {
  planVizContainer().selectAll("rect.search-active")
    .classed("search-active", false);
  if (!domId) return;
  var el = document.getElementById(domId);
  if (!el) return;
  var rect = el.querySelector(":scope > rect");
  if (rect) rect.classList.add("search-active");
}

function clearPlanVizSearchHighlights() {
  var container = planVizContainer();
  container.selectAll(".search-match").classed("search-match", false);
  container.selectAll(".search-active").classed("search-active", false);
  container.selectAll(".search-dimmed").classed("search-dimmed", false);
}

function updatePlanVizSearchCount() {
  var el = document.getElementById("plan-viz-search-count");
  if (!el) return;
  var matches = planVizSearchState.matches;
  if (planVizSearchState.query === "") {
    el.textContent = "";
    el.classList.remove("no-match");
  } else if (matches.length === 0) {
    el.textContent = "0/0";
    el.classList.add("no-match");
  } else {
    el.textContent = (planVizSearchState.index + 1) + "/" + matches.length;
    el.classList.remove("no-match");
  }
}

/* Center and scale the viewport on the given DOM element using d3-zoom. */
function zoomToNode(domId) {
  var el = document.getElementById(domId);
  if (!el || !planVizZoom) return;
  var svg = planVizContainer().select("svg");
  var svgNode = svg.node();
  if (!svgNode) return;
  var vb = svgNode.viewBox && svgNode.viewBox.baseVal;
  if (!vb || vb.width === 0 || vb.height === 0) return;

  var bbox;
  try {
    bbox = el.getBBox();
  } catch (e) {
    return;
  }
  if (!bbox || bbox.width === 0 || bbox.height === 0) return;

  // Aim to fill ~50% of the viewport so the matched node is prominent but
  // still in context. Clamp to the configured zoom range.
  var scale = Math.min(
    vb.width / bbox.width / 2,
    vb.height / bbox.height / 2,
    PlanVizConstants.zoomMax
  );
  scale = Math.max(scale, PlanVizConstants.zoomMin);

  var bcx = bbox.x + bbox.width / 2;
  var bcy = bbox.y + bbox.height / 2;
  var vcx = vb.x + vb.width / 2;
  var vcy = vb.y + vb.height / 2;
  var transform = d3.zoomIdentity
    .translate(vcx - bcx * scale, vcy - bcy * scale)
    .scale(scale);

  svg.transition().duration(400).call(planVizZoom.transform, transform);
}

/*
 * After a render or mode switch, reapply the active query against the fresh DOM so highlights
 * survive re-layout, or clear stale highlights/counts when the query was cleared before switching.
 */
function reapplyPlanVizSearch() {
  runPlanVizSearch(planVizSearchState.query, false);
}

document.addEventListener("DOMContentLoaded", function () {
  if (shouldRenderPlanViz()) {
    initPlanVizControls();
    renderPlanViz(currentPlanVizMode);
  }

  var zoomInBtn = document.getElementById("plan-viz-zoom-in");
  if (zoomInBtn) {
    zoomInBtn.addEventListener("click", function () {
      planVizZoomBy(PlanVizConstants.zoomStep);
    });
  }
  var zoomOutBtn = document.getElementById("plan-viz-zoom-out");
  if (zoomOutBtn) {
    zoomOutBtn.addEventListener("click", function () {
      planVizZoomBy(1 / PlanVizConstants.zoomStep);
    });
  }
  var zoomResetBtn = document.getElementById("plan-viz-zoom-reset");
  if (zoomResetBtn) {
    zoomResetBtn.addEventListener("click", planVizZoomReset);
  }

  setupPlanVizSearch();

  // Keyboard shortcuts when the SVG is focused or the user hovers over it.
  document.addEventListener("keydown", function (event) {
    if (event.ctrlKey || event.metaKey || event.altKey || renderedPlanVizMode === "classic") {
      return;
    }
    var tag = event.target && event.target.tagName;
    if (tag === "INPUT" || tag === "TEXTAREA" || event.target.isContentEditable) return;
    var graphEl = document.getElementById("plan-viz-graph");
    if (!graphEl || !graphEl.matches(":hover")) return;
    if (event.key === "+" || event.key === "=") {
      planVizZoomBy(PlanVizConstants.zoomStep);
      event.preventDefault();
    } else if (event.key === "-" || event.key === "_") {
      planVizZoomBy(1 / PlanVizConstants.zoomStep);
      event.preventDefault();
    } else if (event.key === "0") {
      planVizZoomReset();
      event.preventDefault();
    }
  });

  // Copy physical plan text to clipboard
  var copyPlanBtn = document.getElementById("copy-plan-btn");
  if (copyPlanBtn) {
    copyPlanBtn.addEventListener("click", function () {
      var planEl = document.getElementById("physical-plan-details");
      var text = planEl ? planEl.textContent : "";
      navigator.clipboard.writeText(text.trim()).then(function () {
        if (typeof showToast === "function") {
          showToast("Plan copied to clipboard", "success");
        }
      });
    });
  }

  // Copy shareable link to clipboard
  var copyLinkBtn = document.getElementById("copy-link-btn");
  if (copyLinkBtn) {
    copyLinkBtn.addEventListener("click", function () {
      navigator.clipboard.writeText(window.location.href).then(function () {
        if (typeof showToast === "function") {
          showToast("Link copied to clipboard", "success");
        }
      });
    });
  }
});

// Panel show/hide
$(function() {
  $("#plan-viz-panel-close").on("click", function() {
    $("#plan-viz-details-col").addClass("d-none");
    $("#plan-viz-graph-col").removeClass("col-8").addClass("col-12");
  });
});

function showDetailsPanel() {
  var col = document.getElementById("plan-viz-details-col");
  var graphCol = document.getElementById("plan-viz-graph-col");
  if (col && graphCol) {
    col.classList.remove("d-none");
    graphCol.classList.remove("col-12");
    graphCol.classList.add("col-8");
  }
}
