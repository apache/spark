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

/**
 * @jest-environment jsdom
 */

import { readFileSync } from 'fs';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { jest } from '@jest/globals';
import '../../core/src/main/resources/org/apache/spark/ui/static/jquery.min.js';

// spark-sql-viz.js is a classic (non-module) script, so read it and return the helpers under test.
const __dirname = dirname(fileURLToPath(import.meta.url));
const vizPath = join(
  __dirname,
  '../../core/src/main/resources/org/apache/spark/ui/static/sql/spark-sql-viz.js');
const src = readFileSync(vizPath, 'utf8');

document.body.innerHTML = '<button id="plan-viz-download-btn"></button>';
const {
  applyModeNodeLabels,
  buildMetricsTable,
  filterMetricRows,
  formatClassicClusterLabel,
  formatClassicNodeLabel,
  getPlanVizMode,
  postprocessForAdditionalMetrics,
  preprocessGraphLayout,
  reserveClusterLabelWidths,
  restoreNodeWidths,
  setupLayoutForSparkPlanCluster,
  setupSelectionForSparkPlanNode,
  setupTooltipForSparkPlanNode,
  stripStageAndTaskMetrics,
  updatePlanVizModeButtons
} = new Function(
  src +
  '\nreturn { applyModeNodeLabels, buildMetricsTable, filterMetricRows,' +
  ' formatClassicClusterLabel, formatClassicNodeLabel, getPlanVizMode,' +
  ' postprocessForAdditionalMetrics, preprocessGraphLayout, reserveClusterLabelWidths,' +
  ' restoreNodeWidths, setupLayoutForSparkPlanCluster, setupSelectionForSparkPlanNode,' +
  ' setupTooltipForSparkPlanNode, stripStageAndTaskMetrics, updatePlanVizModeButtons };')();

// A size metric renders a nested Total/Min/Med/Max stat sub-table inside its value cell.
const SIZE_VALUE =
  'total (min, med, max (stageId: taskId))\n25.0 MiB (3.8 MiB, N/A, 4.8 MiB (stage 2.0: task 4))';

function renderPanel(metrics) {
  document.body.innerHTML = buildMetricsTable(metrics, false, true);
  return document.body;
}

test('filterMetricRows keeps the matched metric value visible', function () {
  const body = renderPanel([
    { name: 'shuffle bytes written', value: SIZE_VALUE, type: 'size' },
    { name: 'number of output rows', value: '10', type: 'sum' }
  ]);

  filterMetricRows(body, 'shuffle');

  const outerRows = [...body.querySelectorAll('table.sortable > tbody > tr')];
  const matched = outerRows.find(r => /shuffle bytes written/.test(r.cells[0].textContent));
  const other = outerRows.find(r => /output rows/.test(r.cells[0].textContent));

  expect(matched.style.display).toBe('');
  expect(other.style.display).toBe('none');

  // The nested stat sub-table rows must not be hidden, else the value renders blank.
  const statRows = matched.querySelectorAll('td table tr');
  expect(statRows.length).toBeGreaterThan(0);
  statRows.forEach(r => expect(r.style.display).not.toBe('none'));
  expect(matched.cells[1].textContent).toContain('25.0 MiB');
});

test('filterMetricRows restores all rows when the query is cleared', function () {
  const body = renderPanel([
    { name: 'shuffle bytes written', value: SIZE_VALUE, type: 'size' },
    { name: 'number of output rows', value: '10', type: 'sum' }
  ]);

  filterMetricRows(body, 'shuffle');
  filterMetricRows(body, '');

  body.querySelectorAll('table.sortable > tbody > tr')
    .forEach(r => expect(r.style.display).toBe(''));
});

test('an average metric of 1,000 or more renders its min, med, max and task', function () {
  // The stage link needs these globals of the page.
  window.uiRoot = '';
  window.appBasePath = '';
  document.body.innerHTML = buildMetricsTable([{
    name: 'avg hash probes per key',
    value: '(min, med, max (stageId: taskId)):\n' +
      '(30,000, 30,000.5, 1,250,000 (stage 3.0: task 12))',
    type: 'average'
  }], true, false);

  const statRow = document.body.querySelector('td table tbody tr');
  expect([...statRow.cells].map(c => c.textContent))
    .toEqual(['30,000', '30,000.5', '1,250,000', '3.0', '12']);
});

test('a V2 custom metric in the size format renders its total, min, med and max', function () {
  // A Python data source reports its size metrics in the size format under a V2 custom type.
  document.body.innerHTML = buildMetricsTable([{
    name: 'data sent to Python workers',
    value: 'total (min, med, max (stageId: taskId))\n' +
      '1.2 KiB (300.0 B, 400.0 B, 500.0 B (driver))',
    type: 'v2Custom_org.apache.spark.sql.execution.datasources.v2.python.PythonCustomMetric'
  }], false, false);

  const statTable = document.body.querySelector('td table');
  expect([...statTable.querySelectorAll('th')].map(c => c.textContent))
    .toEqual(['Total', 'Min', 'Med', 'Max']);
  expect([...statTable.querySelectorAll('td')].map(c => c.textContent))
    .toEqual(['1.2 KiB', '300.0 B', '400.0 B', '500.0 B (driver)']);
});

test('a metric of an unknown type renders its total, stage and task', function () {
  // The stage link needs these globals of the page.
  window.uiRoot = '';
  window.appBasePath = '';
  document.body.innerHTML = buildMetricsTable([{
    name: 'engine metric',
    value: 'total (min, med, max (stageId: taskId))\n' +
      '[unknown] 6 ([unknown] 1, [unknown] 2, [unknown] 3 (stage 1.0: task 7))',
    type: 'someEngineType'
  }], true, false);

  const statTable = document.body.querySelector('td table');
  expect([...statTable.querySelectorAll('th')].map(c => c.textContent))
    .toEqual(['Total', 'Min', 'Med', 'Max', 'Stage', 'Task']);
  expect([...statTable.querySelectorAll('td')].map(c => c.textContent))
    .toEqual(['[unknown] 6', '[unknown] 1', '[unknown] 2', '[unknown] 3', '1.0', '7']);
});

// postprocessForAdditionalMetrics() runs on every render, including each detailed-mode re-render.
test('postprocessForAdditionalMetrics does not stack click handlers across renders', function () {
  document.body.innerHTML = '<input type="checkbox" id="stageId-and-taskId-checkbox">';
  window.localStorage.setItem('stageId-and-taskId-checked', 'true');
  postprocessForAdditionalMetrics();
  postprocessForAdditionalMetrics();
  postprocessForAdditionalMetrics();

  // The saved checkbox state is still restored.
  const checkbox = document.getElementById('stageId-and-taskId-checkbox');
  expect(checkbox.checked).toBe(true);

  // Each run of the click handler saves the checkbox state once.
  const setItem = jest.spyOn(Storage.prototype, 'setItem');
  checkbox.click();
  expect(setItem.mock.calls).toEqual([['stageId-and-taskId-checked', false]]);
  setItem.mockRestore();
});

test('stripStageAndTaskMetrics strips stage/task annotations while preserving custom values',
  function () {
    expect(stripStageAndTaskMetrics(SIZE_VALUE)).toBe(
      'total (min, med, max)\n25.0 MiB (3.8 MiB, N/A, 4.8 MiB)');

    expect(stripStageAndTaskMetrics(
      '(min, med, max (stageId: taskId)):\n(1.2, 2.2, 6.3 (stage 3.0: task 12))'))
      .toBe('(min, med, max):\n(1.2, 2.2, 6.3)');

    expect(stripStageAndTaskMetrics(
      'total (min, med, max (stageId: taskId))\n1.2 KiB (300.0 B, 400.0 B, 500.0 B (driver))'))
      .toBe('total (min, med, max)\n1.2 KiB (300.0 B, 400.0 B, 500.0 B (driver))');

    // Single-line custom V2 metric text that happens to mention "stage" and "task" stays intact.
    expect(stripStageAndTaskMetrics('(staged tasks: 5)')).toBe('(staged tasks: 5)');
  });

test('formatClassicNodeLabel formats full name, metrics, XSS escaping and stage/task toggle',
  function () {
    const longName = 'Scan parquet spark_catalog.long_schema_name.long_table_name <v2>';
    const details = {
      name: longName,
      metrics: [
        { name: 'rows <read & filtered>', value: '1,000 <raw & ok>' },
        { name: 'custom v2 metric', value: '(staged tasks: 5)' },
        { name: 'scan time', value: SIZE_VALUE }
      ]
    };

    expect(formatClassicNodeLabel(details, false)).toBe(
      '<b>Scan parquet spark_catalog.long_schema_name.long_table_name &lt;v2&gt;</b><br><br>' +
      'rows &lt;read &amp; filtered&gt;: 1,000 &lt;raw &amp; ok&gt;<br>' +
      'custom v2 metric (staged tasks: 5)<br>' +
      'scan time total (min, med, max)<br>' +
      '25.0 MiB (3.8 MiB, N/A, 4.8 MiB)');

    expect(formatClassicNodeLabel(details, true)).toBe(
      '<b>Scan parquet spark_catalog.long_schema_name.long_table_name &lt;v2&gt;</b><br><br>' +
      'rows &lt;read &amp; filtered&gt;: 1,000 &lt;raw &amp; ok&gt;<br>' +
      'custom v2 metric (staged tasks: 5)<br>' +
      'scan time total (min, med, max (stageId: taskId))<br>' +
      '25.0 MiB (3.8 MiB, N/A, 4.8 MiB (stage 2.0: task 4))');
  });

test('formatClassicNodeLabel pads metric-less nodes and preserves full name', function () {
  const longName = 'Scan parquet spark_catalog.some_long_schema.some_long_table';
  expect(formatClassicNodeLabel({ name: longName, metrics: [] }, false))
    .toBe('<br><b>' + longName + '</b><br><br>');
});

test('formatClassicClusterLabel formats WholeStageCodegen duration cleanly', function () {
  const cluster = {
    name: 'WholeStageCodegen (1)',
    metrics: [{ name: 'duration', value: SIZE_VALUE }]
  };
  expect(formatClassicClusterLabel(cluster, false)).toBe(
    'WholeStageCodegen (1)\nduration: total (min, med, max)\n25.0 MiB (3.8 MiB, N/A, 4.8 MiB)');
  expect(formatClassicClusterLabel(cluster, true)).toBe(
    'WholeStageCodegen (1)\nduration: ' + SIZE_VALUE);
  expect(formatClassicClusterLabel({ name: 'WholeStageCodegen (2)', metrics: [] }, false))
    .toBe('WholeStageCodegen (2)');
});

test('getPlanVizMode resolves defaults, stored modes and 4.2 detailed-labels migration',
  function () {
    window.localStorage.clear();
    expect(getPlanVizMode()).toBe('compact');

    // Migrates Spark 4.2 detailed-labels-checked when plan-viz-mode is unset.
    window.localStorage.setItem('detailed-labels-checked', 'true');
    expect(getPlanVizMode()).toBe('detailed');

    window.localStorage.setItem('plan-viz-mode', 'classic');
    expect(getPlanVizMode()).toBe('classic');

    window.localStorage.setItem('plan-viz-mode', 'compact');
    expect(getPlanVizMode()).toBe('compact');

    // Unknown stored values fall back safely.
    window.localStorage.setItem('plan-viz-mode', 'unknown');
    expect(getPlanVizMode()).toBe('detailed');
    window.localStorage.clear();
  });

test('updatePlanVizModeButtons marks only the active mode button', function () {
  document.body.innerHTML =
    '<div id="plan-viz-mode-group">' +
      '<button data-viz-mode="compact" class="active" aria-pressed="true">Compact</button>' +
      '<button data-viz-mode="detailed" aria-pressed="false">Detailed</button>' +
      '<button data-viz-mode="classic" aria-pressed="false">Classic</button>' +
    '</div>';

  updatePlanVizModeButtons('classic');
  const buttons = [...document.querySelectorAll('#plan-viz-mode-group button')];
  expect(buttons.map(b => [b.getAttribute('data-viz-mode'),
    b.classList.contains('active'), b.getAttribute('aria-pressed')]))
    .toEqual([
      ['compact', false, 'false'],
      ['detailed', false, 'false'],
      ['classic', true, 'true']
    ]);
});

test('preprocessGraphLayout applies mode spacing and edge-label policy', function () {
  window.d3 = { curveBasis: 'curveBasis' };
  const makeFakeGraph = () => {
    const graphAttrs = {};
    const nodes = {
      c1: { isCluster: true, label: 'WholeStageCodegen (1)' },
      n1: { isCluster: false, label: 'Scan' }
    };
    const edges = [{ v: 'n1', w: 'n2', label: '1,000' }];
    return {
      graph: () => graphAttrs,
      nodes: () => Object.keys(nodes),
      node: v => nodes[v],
      edges: () => edges,
      edge: e => e,
      setEdge: (v, w, attrs) => { edges[0] = Object.assign({ v, w }, attrs); }
    };
  };

  const compactGraph = makeFakeGraph();
  preprocessGraphLayout(compactGraph, false);
  expect(compactGraph.graph()).toEqual({ ranksep: '35', nodesep: '15' });
  expect(compactGraph.node('n1').padding).toBe('3');
  expect(compactGraph.edge(compactGraph.edges()[0]).label).toBe('1,000');

  const classicGraph = makeFakeGraph();
  preprocessGraphLayout(classicGraph, true);
  expect(classicGraph.graph()).toEqual({ ranksep: '70', nodesep: '50' });
  expect(classicGraph.node('n1').padding).toBe('5');
  expect(classicGraph.edge(classicGraph.edges()[0]).label).toBe('');
  delete window.d3;
});

test('setupLayoutForSparkPlanCluster grows vertically for multi-line labels and centers fallback',
  function () {
    const makeSelection = (map) => ({
      empty: () => false,
      attr: (k, v) => {
        if (v === undefined) return map[k];
        map[k] = String(v);
        return makeSelection(map);
      }
    });

    // Cluster c1: width 300 (fits 260px label); c2: width 150 (narrower than 300px label).
    // Child nodes omit width/height (dagre-d3 strips them in postProcessGraph).
    const rects = {
      cluster1: { x: '-150', y: '-100', width: '300', height: '200' },
      cluster2: { x: '-75', y: '-100', width: '150', height: '200' },
      node1: { x: '-60', y: '-25', width: '120', height: '50' },
      node2: { x: '-60', y: '-25', width: '120', height: '50' }
    };
    const labels = {
      cluster1: { bbox: { width: 260, height: 60 }, attrs: {} },
      cluster2: { bbox: { width: 300, height: 60 }, attrs: {} }
    };
    const fakeSvg = {
      select: (sel) => {
        if (sel.endsWith(' rect')) {
          const id = sel.slice(1, -5);
          return makeSelection(rects[id]);
        }
        const id = sel.slice(1);
        return {
          select: (sub) => {
            if (sub === 'rect') return makeSelection(rects[id]);
            return {
              empty: () => false,
              node: () => ({ getBBox: () => labels[id].bbox }),
              select: () => makeSelection(labels[id].attrs)
            };
          }
        };
      }
    };
    // Cluster tops at y=0, child tops at y=25 => 25px clearance; label needs 60 + 16 = 76px (+51).
    const nodes = {
      c1: { id: 'cluster1', isCluster: true, x: 200, y: 100 },
      c2: { id: 'cluster2', isCluster: true, x: 600, y: 100 },
      n1: { id: 'node1', isCluster: false, x: 200, y: 50 },
      n2: { id: 'node2', isCluster: false, x: 600, y: 50 }
    };
    const fakeGraph = {
      nodes: () => Object.keys(nodes),
      node: (v) => nodes[v],
      children: (v) => v === 'c1' ? ['n1'] : (v === 'c2' ? ['n2'] : [])
    };

    setupLayoutForSparkPlanCluster(fakeGraph, fakeSvg);

    expect(parseFloat(rects.cluster1.y)).toBe(-151);
    expect(parseFloat(rects.cluster1.height)).toBe(251);
    expect(parseFloat(rects.cluster1.width)).toBe(300);
    expect(parseFloat(rects.cluster2.y)).toBe(-151);
    expect(parseFloat(rects.cluster2.height)).toBe(251);
    expect(parseFloat(rects.cluster2.width)).toBe(320);
    expect(parseFloat(rects.cluster2.x)).toBe(-160);
    expect(labels.cluster2.attrs['text-anchor']).toBe('end');
  });

test('applyModeNodeLabels updates nodes and clusters according to mode', function () {
  const details = {
    cluster1: {
      name: 'WholeStageCodegen (1)',
      metrics: [{ name: 'duration', value: SIZE_VALUE }]
    },
    node1: {
      name: 'Scan parquet spark_catalog.long_schema.long_table',
      metrics: [{ name: 'number of output rows', value: '1,000' }]
    },
    node2: {
      name: 'Filter',
      metrics: []
    }
  };
  document.body.innerHTML =
    '<input type="checkbox" id="stageId-and-taskId-checkbox">';
  window.d3 = {
    select: () => ({ text: () => JSON.stringify(details) })
  };

  const makeGraph = () => {
    const nodes = {
      c1: { id: 'cluster1', isCluster: true, label: '(1) / 25.0 MiB' },
      n1: { id: 'node1', isCluster: false, label: 'Scan parquet...long_table' },
      n2: { id: 'node2', isCluster: false, label: 'Filter' }
    };
    return { nodes: () => Object.keys(nodes), node: v => nodes[v] };
  };

  // compact: leaves DOT labels untouched.
  const compactG = makeGraph();
  applyModeNodeLabels(compactG, 'compact');
  expect(compactG.node('c1').label).toBe('(1) / 25.0 MiB');
  expect(compactG.node('n1').label).toBe('Scan parquet...long_table');
  expect(compactG.node('n1').labelType).toBeUndefined();

  // detailed: leaves clusters untouched, injects HTML table on leaf nodes with metrics only.
  const detailedG = makeGraph();
  applyModeNodeLabels(detailedG, 'detailed');
  expect(detailedG.node('c1').label).toBe('(1) / 25.0 MiB');
  expect(detailedG.node('n1').labelType).toBe('html');
  expect(detailedG.node('n1').label).toContain('<table');
  expect(detailedG.node('n1').label).toContain('number of output rows');
  expect(detailedG.node('n2').label).toBe('Filter');
  expect(detailedG.node('n2').labelType).toBeUndefined();

  // classic: sets full cluster label and HTML plain-text labels on all leaf nodes.
  const classicG = makeGraph();
  applyModeNodeLabels(classicG, 'classic');
  expect(classicG.node('c1').label).toBe(
    'WholeStageCodegen (1)\nduration: total (min, med, max)\n25.0 MiB (3.8 MiB, N/A, 4.8 MiB)');
  expect(classicG.node('n1').labelType).toBe('html');
  expect(classicG.node('n1').label).toBe(
    '<b>Scan parquet spark_catalog.long_schema.long_table</b><br><br>' +
    'number of output rows: 1,000');
  expect(classicG.node('n2').labelType).toBe('html');
  expect(classicG.node('n2').label).toBe('<br><b>Filter</b><br><br>');

  delete window.d3;
});

test('mode switch while collapsed defers rendering until expanded', function () {
  window.localStorage.clear();
  document.body.innerHTML =
    '<button id="plan-viz-download-btn"></button>' +
    '<span id="plan-viz-graph-arrow" class="arrow-open"></span>' +
    '<div id="plan-viz-mode-group">' +
      '<button data-viz-mode="compact" class="active" aria-pressed="true">Compact</button>' +
      '<button data-viz-mode="detailed" aria-pressed="false">Detailed</button>' +
      '<button data-viz-mode="classic" aria-pressed="false">Classic</button>' +
    '</div>' +
    '<div id="plan-viz-content" style="display:flex">' +
      '<input type="checkbox" id="stageId-and-taskId-checkbox">' +
    '</div>';

  // Minimal d3 stub sufficient for togglePlanViz().
  window.d3 = {
    select: (sel) => {
      const el = document.querySelector(sel);
      return {
        each: (fn) => { if (el) fn.call(el); },
        classed: (cls) => Boolean(el && el.classList.contains(cls)),
        style: (prop, val) => { if (el) el.style[prop] = val; }
      };
    }
  };

  const renderedCalls = [];
  const sandbox = new Function(
    'onRender',
    src +
    '\nrenderPlanViz = function(mode) {' +
    '  mode = mode || currentPlanVizMode || getPlanVizMode();' +
    '  currentPlanVizMode = mode;' +
    '  renderedPlanVizMode = mode;' +
    '  onRender(mode, document.getElementById("plan-viz-content").style.display);' +
    '};' +
    'return { initPlanVizControls, renderPlanViz, togglePlanViz };')(
    (mode, display) => renderedCalls.push({ mode, display }));

  sandbox.initPlanVizControls();
  sandbox.renderPlanViz('compact');
  expect(renderedCalls).toEqual([{ mode: 'compact', display: 'flex' }]);

  // Collapse the section, then switch to Classic: buttons/storage update, but no hidden render.
  sandbox.togglePlanViz();
  expect(document.getElementById('plan-viz-content').style.display).toBe('none');
  document.querySelector('button[data-viz-mode="classic"]').click();
  expect(renderedCalls).toHaveLength(1);
  expect(window.localStorage.getItem('plan-viz-mode')).toBe('classic');
  expect(document.querySelector('button[data-viz-mode="classic"]').classList.contains('active'))
    .toBe(true);

  // Expanding shows #plan-viz-content before triggering the deferred Classic render.
  sandbox.togglePlanViz();
  expect(renderedCalls).toEqual([
    { mode: 'compact', display: 'flex' },
    { mode: 'classic', display: 'flex' }
  ]);

  // Collapse, switch away and back to Classic, then expand: no unnecessary re-render.
  sandbox.togglePlanViz();
  document.querySelector('button[data-viz-mode="compact"]').click();
  document.querySelector('button[data-viz-mode="classic"]').click();
  sandbox.togglePlanViz();
  expect(renderedCalls).toHaveLength(2);

  delete window.d3;
  window.localStorage.clear();
});

test('in-memory mode state isolates this tab from localStorage changes in other tabs', function () {
  window.localStorage.clear();
  document.body.innerHTML =
    '<button id="plan-viz-download-btn"></button>' +
    '<span id="plan-viz-graph-arrow" class="arrow-open"></span>' +
    '<div id="plan-viz-mode-group">' +
      '<button data-viz-mode="compact" class="active" aria-pressed="true">Compact</button>' +
      '<button data-viz-mode="detailed" aria-pressed="false">Detailed</button>' +
      '<button data-viz-mode="classic" aria-pressed="false">Classic</button>' +
    '</div>' +
    '<div id="plan-viz-content" style="display:flex">' +
      '<div id="plan-viz-graph">' +
        '<input type="checkbox" id="stageId-and-taskId-checkbox">' +
        '<div id="plan-viz-search-collapsed"><button id="plan-viz-search-toggle"></button></div>' +
        '<div id="plan-viz-search-expanded" class="d-none">' +
          '<input id="plan-viz-search-input">' +
          '<button id="plan-viz-search-prev"></button>' +
          '<button id="plan-viz-search-next"></button>' +
          '<button id="plan-viz-search-close"></button>' +
        '</div>' +
      '</div>' +
    '</div>';

  const renderedModes = [];
  const sandbox = new Function(
    'onRender',
    src +
    '\nrenderPlanViz = function(mode) {' +
    '  mode = mode || currentPlanVizMode || getPlanVizMode();' +
    '  currentPlanVizMode = mode;' +
    '  renderedPlanVizMode = mode;' +
    '  onRender(mode);' +
    '};' +
    'return { initPlanVizControls, renderPlanViz, setupPlanVizSearch };')(
    (mode) => renderedModes.push(mode));

  // Tab opens in Compact mode (initPlanVizControls wires #stageId-and-taskId-checkbox once).
  sandbox.initPlanVizControls();
  sandbox.renderPlanViz('compact');
  sandbox.setupPlanVizSearch();
  expect(renderedModes).toEqual(['compact']);

  // Another tab switches localStorage to Classic and checks stageId/taskId.
  window.localStorage.setItem('plan-viz-mode', 'classic');
  window.localStorage.setItem('stageId-and-taskId-checked', 'true');

  // "/" search shortcut must still work while this tab displays Compact.
  const graphEl = document.getElementById('plan-viz-graph');
  graphEl.matches = (sel) => sel === ':hover';
  document.dispatchEvent(new KeyboardEvent('keydown', { key: '/', bubbles: true }));
  expect(document.getElementById('plan-viz-search-expanded').classList.contains('d-none'))
    .toBe(false);

  // Toggling stage/task in this Compact tab must NOT silently switch it to Classic.
  document.getElementById('stageId-and-taskId-checkbox').click();
  expect(renderedModes).toEqual(['compact']);

  // Clicking Classic in this tab must still work even though localStorage is already "classic",
  // and must not overwrite this tab's checkbox state from another tab's localStorage write.
  document.getElementById('stageId-and-taskId-checkbox').checked = false;
  window.localStorage.setItem('stageId-and-taskId-checked', 'true');
  document.querySelector('button[data-viz-mode="classic"]').click();
  expect(renderedModes).toEqual(['compact', 'classic']);
  expect(document.getElementById('stageId-and-taskId-checkbox').checked).toBe(false);

  // Switch this tab to Detailed, then another tab writes Classic to localStorage:
  // toggling stage/task in this tab must re-render Detailed, not Classic.
  document.querySelector('button[data-viz-mode="detailed"]').click();
  window.localStorage.setItem('plan-viz-mode', 'classic');
  document.getElementById('stageId-and-taskId-checkbox').click();
  expect(renderedModes).toEqual(['compact', 'classic', 'detailed', 'detailed']);

  window.localStorage.clear();
});

test('controls initialize and switch modes when localStorage is blocked or full', function () {
  document.body.innerHTML =
    '<button id="plan-viz-download-btn"></button>' +
    '<span id="plan-viz-graph-arrow" class="arrow-open"></span>' +
    '<div id="plan-viz-mode-group">' +
      '<button data-viz-mode="compact" class="active" aria-pressed="true">Compact</button>' +
      '<button data-viz-mode="detailed" aria-pressed="false">Detailed</button>' +
      '<button data-viz-mode="classic" aria-pressed="false">Classic</button>' +
    '</div>' +
    '<div id="plan-viz-content" style="display:flex">' +
      '<input type="checkbox" id="stageId-and-taskId-checkbox">' +
    '</div>';

  // 1. Blocked site storage: accessing window.localStorage itself throws SecurityError.
  const origStorageDesc = Object.getOwnPropertyDescriptor(window, 'localStorage');
  Object.defineProperty(window, 'localStorage', {
    configurable: true,
    get() { throw new Error('Access is denied for this document.'); }
  });
  try {
    const rendered = [];
    const sandbox = new Function(
      'onRender',
      src +
      '\nrenderPlanViz = function(mode) {' +
      '  mode = mode || currentPlanVizMode || getPlanVizMode();' +
      '  currentPlanVizMode = mode;' +
      '  renderedPlanVizMode = mode;' +
      '  onRender(mode);' +
      '};' +
      'return { initPlanVizControls, renderPlanViz };')(
      (mode) => rendered.push(mode));

    expect(() => sandbox.initPlanVizControls()).not.toThrow();
    sandbox.renderPlanViz();
    expect(rendered).toEqual(['compact']);

    document.querySelector('button[data-viz-mode="classic"]').click();
    expect(rendered).toEqual(['compact', 'classic']);
  } finally {
    Object.defineProperty(window, 'localStorage', origStorageDesc);
  }

  // 2. Full storage: setItem throws QuotaExceededError; mode switching must still render.
  const setItemSpy = jest.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
    throw new Error('QuotaExceededError');
  });
  try {
    document.body.innerHTML =
      '<button id="plan-viz-download-btn"></button>' +
      '<span id="plan-viz-graph-arrow" class="arrow-open"></span>' +
      '<div id="plan-viz-mode-group">' +
        '<button data-viz-mode="compact" class="active" aria-pressed="true">Compact</button>' +
        '<button data-viz-mode="detailed" aria-pressed="false">Detailed</button>' +
        '<button data-viz-mode="classic" aria-pressed="false">Classic</button>' +
      '</div>' +
      '<div id="plan-viz-content" style="display:flex">' +
        '<input type="checkbox" id="stageId-and-taskId-checkbox">' +
      '</div>';

    const rendered = [];
    const sandbox = new Function(
      'onRender',
      src +
      '\nrenderPlanViz = function(mode) {' +
      '  mode = mode || currentPlanVizMode || getPlanVizMode();' +
      '  currentPlanVizMode = mode;' +
      '  renderedPlanVizMode = mode;' +
      '  onRender(mode);' +
      '};' +
      'return { initPlanVizControls, renderPlanViz };')(
      (mode) => rendered.push(mode));

    sandbox.initPlanVizControls();
    sandbox.renderPlanViz('compact');
    document.querySelector('button[data-viz-mode="classic"]').click();
    expect(rendered).toEqual(['compact', 'classic']);
    document.getElementById('stageId-and-taskId-checkbox').click();
    expect(rendered).toEqual(['compact', 'classic', 'classic']);
  } finally {
    setItemSpy.mockRestore();
  }
});

test('SVG download expands and renders a pending collapsed mode switch while DOT stays collapsed',
  async function () {
    window.localStorage.clear();
    document.body.innerHTML =
      '<select id="plan-viz-format-select">' +
        '<option value="svg">SVG</option>' +
        '<option value="dot">DOT</option>' +
      '</select>' +
      '<button id="plan-viz-download-btn"></button>' +
      '<span id="plan-viz-graph-arrow" class="arrow-open"></span>' +
      '<div id="plan-viz-mode-group">' +
        '<button data-viz-mode="compact" class="active" aria-pressed="true">Compact</button>' +
        '<button data-viz-mode="detailed" aria-pressed="false">Detailed</button>' +
        '<button data-viz-mode="classic" aria-pressed="false">Classic</button>' +
      '</div>' +
      '<div id="plan-viz-content" style="display:flex">' +
        '<div id="plan-viz-graph"><input type="checkbox" id="stageId-and-taskId-checkbox"></div>' +
      '</div>' +
      '<div id="plan-viz-metadata"><div class="dot-file">digraph G { 0; }</div></div>';

    const wrapEl = (el) => ({
      empty: () => !el,
      node: () => el,
      each: (fn) => { if (el) fn.call(el); },
      classed: (cls) => Boolean(el && el.classList.contains(cls)),
      style: (prop, val) => { if (el) el.style[prop] = val; },
      text: () => el ? el.textContent : '',
      select: (sub) => wrapEl(el ? el.querySelector(sub) : null),
      insert: () => ({ text: () => {} }),
      attr: () => {}
    });
    window.d3 = {
      select: (sel) => wrapEl(typeof sel === 'string' ? document.querySelector(sel) : sel)
    };
    window.uiRoot = '';
    const origFetch = window.fetch;
    window.fetch = jest.fn().mockResolvedValue({ text: async () => '' });

    const downloads = [];
    const rendered = [];
    try {
      const sandbox = new Function(
        'onRender', 'onDownload',
        src +
        '\nrenderPlanViz = function(mode) {' +
        '  mode = mode || currentPlanVizMode || getPlanVizMode();' +
        '  currentPlanVizMode = mode;' +
        '  renderedPlanVizMode = mode;' +
        '  const graph = document.getElementById("plan-viz-graph");' +
        '  const oldSvg = graph.querySelector("svg");' +
        '  if (oldSvg) oldSvg.remove();' +
        '  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");' +
        '  svg.setAttribute("data-mode", mode);' +
        '  svg.setAttribute("viewBox", "0 0 100 50");' +
        '  graph.appendChild(svg);' +
        '  onRender(mode, document.getElementById("plan-viz-content").style.display);' +
        '};' +
        'downloadPlanBlob = function(blob, ext) {' +
        '  onDownload(blob, ext);' +
        '};' +
        'return { initPlanVizControls, renderPlanViz, togglePlanViz };')(
        (mode, display) => rendered.push({ mode, display }),
        (blob, ext) => downloads.push({ blob, ext }));

      sandbox.initPlanVizControls();
      sandbox.renderPlanViz('compact');
      sandbox.togglePlanViz();
      document.querySelector('button[data-viz-mode="classic"]').click();
      expect(rendered).toHaveLength(1);

      // DOT download must not expand or force a Classic render.
      document.getElementById('plan-viz-format-select').value = 'dot';
      document.getElementById('plan-viz-download-btn').click();
      await Promise.resolve();
      expect(rendered).toHaveLength(1);
      expect(document.getElementById('plan-viz-content').style.display).toBe('none');
      expect(downloads[0].ext).toBe('dot');

      // SVG download must expand and render Classic before cloning the SVG.
      document.getElementById('plan-viz-format-select').value = 'svg';
      document.getElementById('plan-viz-download-btn').click();
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(rendered).toEqual([
        { mode: 'compact', display: 'flex' },
        { mode: 'classic', display: 'flex' }
      ]);
      expect(document.getElementById('plan-viz-content').style.display).toBe('flex');
      expect(downloads[1].ext).toBe('svg');
      const svgText = await new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(reader.result);
        reader.onerror = () => reject(reader.error);
        reader.readAsText(downloads[1].blob);
      });
      expect(svgText).toContain('data-mode="classic"');
    } finally {
      window.fetch = origFetch;
      delete window.d3;
      window.localStorage.clear();
    }
  });

test('reserveClusterLabelWidths widens one child per cluster and restoreNodeWidths reverts it',
  function () {
    const nodes = {
      c1: { isCluster: true },
      c2: { isCluster: true },
      c3: { isCluster: true },
      r1: { isCluster: false, width: 80 },
      r2: { isCluster: false, width: 80 },
      r3a: { isCluster: false, width: 90 },
      r3b: { isCluster: false, width: 110 }
    };
    const children = { c1: ['r1'], c2: ['r2'], c3: ['r3a', 'r3b'] };
    const outEdges = { r1: [], r2: [], r3a: [{ v: 'r3a', w: 'r3b' }], r3b: [] };
    const fakeGraph = {
      node: (v) => nodes[v],
      children: (v) => children[v] || [],
      outEdges: (v) => outEdges[v] || []
    };

    const minWidths = new Map([['c1', 360], ['c2', 360], ['c3', 360]]);
    const saved = reserveClusterLabelWidths(fakeGraph, minWidths);

    expect(nodes.r1.width).toBe(360);
    expect(nodes.r2.width).toBe(360);
    // In a multi-node cluster, widens the root child (r3b) rather than lower nodes (r3a).
    expect(nodes.r3a.width).toBe(90);
    expect(nodes.r3b.width).toBe(360);

    restoreNodeWidths(fakeGraph, saved);
    expect(nodes.r1.width).toBe(80);
    expect(nodes.r2.width).toBe(80);
    expect(nodes.r3b.width).toBe(110);
  });

test('setupTooltipForSparkPlanNode sets lazy tooltip attributes without eager instantiation',
  function () {
    document.body.innerHTML =
      '<div id="plan-viz-graph">' +
        '<svg><g class="node" id="node0"><rect></rect></g></svg>' +
      '</div>';

    const fakeGraph = {
      nodes: () => ['0'],
      node: () => ({ id: 'node0', tooltip: 'Range (0, 10)' })
    };

    setupTooltipForSparkPlanNode(fakeGraph);

    const el = document.getElementById('node0');
    expect(el.getAttribute('data-bs-toggle')).toBe('tooltip');
    expect(el.getAttribute('data-bs-placement')).toBe('top');
    expect(el.getAttribute('title')).toBe('Range (0, 10)');
  });

test('pending search debounce does not highlight or dim Classic mode after switching', function () {
  jest.useFakeTimers();
  window.localStorage.clear();
  document.body.innerHTML =
    '<button id="plan-viz-download-btn"></button>' +
    '<span id="plan-viz-graph-arrow" class="arrow-open"></span>' +
    '<div id="plan-viz-mode-group">' +
      '<button data-viz-mode="compact" class="active" aria-pressed="true">Compact</button>' +
      '<button data-viz-mode="classic" aria-pressed="false">Classic</button>' +
    '</div>' +
    '<div id="plan-viz-content" style="display:flex">' +
      '<div id="plan-viz-graph">' +
        '<input type="checkbox" id="stageId-and-taskId-checkbox">' +
        '<div id="plan-viz-search-collapsed"><button id="plan-viz-search-toggle"></button></div>' +
        '<div id="plan-viz-search-expanded">' +
          '<input id="plan-viz-search-input">' +
          '<span id="plan-viz-search-count"></span>' +
          '<button id="plan-viz-search-prev"></button>' +
          '<button id="plan-viz-search-next"></button>' +
          '<button id="plan-viz-search-close"></button>' +
        '</div>' +
        '<svg>' +
          '<g class="node" id="node0"><rect></rect></g>' +
          '<g class="node" id="node1"><rect></rect></g>' +
        '</svg>' +
      '</div>' +
    '</div>' +
    '<div id="plan-viz-metadata"><div class="node-details">' +
      '{"node0":{"name":"BatchScan"},"node1":{"name":"Project"}}' +
    '</div></div>';

  const makeSel = (els) => ({
    nodes: () => els,
    text: () => els[0] ? els[0].textContent : '',
    select: (sub) => {
      const found = els[0] && els[0].querySelector(sub);
      return makeSel(found ? [found] : []);
    },
    selectAll: (sub) => makeSel(els[0] ? [...els[0].querySelectorAll(sub)] : []),
    classed: (cls, val) => {
      els.forEach((e) => e.classList.toggle(cls, val));
      return makeSel(els);
    }
  });
  window.d3 = {
    select: (sel) => makeSel(document.querySelector(sel) ? [document.querySelector(sel)] : [])
  };

  try {
    const fakeGraph = {
      nodes: () => ['0', '1'],
      node: (v) => v === '0'
        ? { id: 'node0', label: 'BatchScan' }
        : { id: 'node1', label: 'Project' },
      parent: () => null
    };
    const sandbox = new Function(
      'fakeGraph',
      src +
      '\nrenderPlanViz = function(mode) {' +
      '  currentPlanVizMode = mode;' +
      '  renderedPlanVizMode = mode;' +
      '  currentPlanGraph = fakeGraph;' +
      '  if (mode !== "classic") reapplyPlanVizSearch();' +
      '};' +
      'return { initPlanVizControls, renderPlanViz, setupPlanVizSearch };')(fakeGraph);

    sandbox.initPlanVizControls();
    sandbox.renderPlanViz('compact');
    sandbox.setupPlanVizSearch();

    // Type in Compact search, switch to Classic at 40 ms (before the 80 ms debounce fires).
    const input = document.getElementById('plan-viz-search-input');
    input.value = 'BatchScan';
    input.dispatchEvent(new Event('input', { bubbles: true }));
    jest.advanceTimersByTime(40);
    document.querySelector('button[data-viz-mode="classic"]').click();
    jest.advanceTimersByTime(80);

    expect(document.querySelectorAll('#plan-viz-graph .search-match')).toHaveLength(0);
    expect(document.querySelectorAll('#plan-viz-graph .search-dimmed')).toHaveLength(0);

    // Switching back to Compact reapplies the typed query that is still shown in the input box.
    document.querySelector('button[data-viz-mode="compact"]').click();
    expect(document.querySelectorAll('#plan-viz-graph .search-match')).toHaveLength(1);
    expect(document.querySelectorAll('#plan-viz-graph .search-dimmed')).toHaveLength(1);
    expect(document.getElementById('plan-viz-search-count').textContent).toBe('1/1');

    // Clearing the input and switching to Classic within the 80 ms debounce window must also
    // clear the stale count/matches when returning to Compact.
    input.value = '';
    input.dispatchEvent(new Event('input', { bubbles: true }));
    jest.advanceTimersByTime(40);
    document.querySelector('button[data-viz-mode="classic"]').click();
    jest.advanceTimersByTime(80);
    document.querySelector('button[data-viz-mode="compact"]').click();
    expect(document.querySelectorAll('#plan-viz-graph .search-match')).toHaveLength(0);
    expect(document.querySelectorAll('#plan-viz-graph .search-dimmed')).toHaveLength(0);
    expect(document.getElementById('plan-viz-search-count').textContent).toBe('');
  } finally {
    jest.useRealTimers();
    delete window.d3;
    window.localStorage.clear();
  }
});

test('setupSelectionForSparkPlanNode toggles details panel only when openDetailsPanel is true',
  function () {
    const setupDom = () => {
      document.body.innerHTML =
        '<div id="plan-viz-graph-col" class="col-12">' +
          '<div id="plan-viz-graph">' +
            '<input type="checkbox" id="stageId-and-taskId-checkbox">' +
            '<svg>' +
              '<g class="cluster" id="cluster0"><rect></rect></g>' +
              '<g class="node" id="node1"><rect></rect></g>' +
              '<g class="node" id="node2"><rect></rect></g>' +
              '<g class="edgePath">' +
                '<path class="path"></path>' +
                '<defs><marker id="arrow1"><path></path></marker></defs>' +
              '</g>' +
            '</svg>' +
          '</div>' +
        '</div>' +
        '<div id="plan-viz-details-col" class="col-4 d-none">' +
          '<span id="plan-viz-details-title">Details</span>' +
          '<div id="plan-viz-details-body"></div>' +
        '</div>';
    };

    const makeSel = (els) => ({
      node: () => els[0] || null,
      attr: (name) => els[0] ? els[0].getAttribute(name) : null,
      each: (fn) => els.forEach((e) => fn.call(e)),
      select: (sub) => {
        const found = els[0] && els[0].querySelector(sub);
        return makeSel(found ? [found] : []);
      },
      selectAll: (sub) => makeSel(els[0] ? [...els[0].querySelectorAll(sub)] : []),
      classed: (cls, val) => {
        els.forEach((e) => e.classList.toggle(cls, val));
        return makeSel(els);
      },
      on: (type, handler) => {
        els.forEach((e) => e.addEventListener(type, handler));
        return makeSel(els);
      }
    });
    window.d3 = {
      select: (sel) => {
        if (typeof sel === 'string') {
          const found = document.querySelector(sel);
          return makeSel(found ? [found] : []);
        }
        return makeSel(sel ? [sel] : []);
      }
    };

    const nodeDetails = {
      cluster0: { name: 'WholeStageCodegen (1)', desc: '', metrics: [], children: ['node1'] },
      node1: { name: 'Scan', desc: '', metrics: [{ name: 'rows', value: '10' }] },
      node2: { name: 'Project', desc: '', metrics: [] }
    };
    const fakeGraph = {
      edges: () => [{ v: '1', w: '2' }],
      edge: () => ({ arrowheadId: 'arrow1' }),
      node: (v) => v === '1' ? { id: 'node1' } : { id: 'node2' }
    };

    try {
      // Classic mode (openDetailsPanel = false): highlights linked nodes/edges, keeps panel hidden.
      setupDom();
      setupSelectionForSparkPlanNode(fakeGraph, false, nodeDetails);
      document.getElementById('node1').dispatchEvent(new MouseEvent('click', { bubbles: true }));
      expect(document.querySelector('#node1 rect').classList.contains('selected')).toBe(true);
      expect(document.querySelector('#node2 rect').classList.contains('linked')).toBe(true);
      expect(document.querySelector('#arrow1 path').classList.contains('linked')).toBe(true);
      expect(document.querySelector('g.edgePath > path').classList.contains('linked')).toBe(true);
      expect(document.getElementById('plan-viz-details-col').classList.contains('d-none'))
        .toBe(true);
      expect(document.getElementById('plan-viz-graph-col').classList.contains('col-12'))
        .toBe(true);

      // Cluster clicks in Classic mode must also leave the side panel closed.
      document.getElementById('cluster0').dispatchEvent(new MouseEvent('click', { bubbles: true }));
      expect(document.getElementById('plan-viz-details-col').classList.contains('d-none'))
        .toBe(true);

      // Compact/Detailed mode (openDetailsPanel = true): highlights and opens side panel.
      setupDom();
      setupSelectionForSparkPlanNode(fakeGraph, true, nodeDetails);
      document.getElementById('node1').dispatchEvent(new MouseEvent('click', { bubbles: true }));
      expect(document.querySelector('#node1 rect').classList.contains('selected')).toBe(true);
      expect(document.querySelector('#node2 rect').classList.contains('linked')).toBe(true);
      expect(document.getElementById('plan-viz-details-col').classList.contains('d-none'))
        .toBe(false);
      expect(document.getElementById('plan-viz-graph-col').classList.contains('col-8')).toBe(true);
      expect(document.getElementById('plan-viz-details-title').textContent).toBe('Scan');

      // Cluster clicks in Compact/Detailed mode open cluster details.
      document.getElementById('cluster0').dispatchEvent(new MouseEvent('click', { bubbles: true }));
      expect(document.querySelector('#cluster0 > rect').classList.contains('selected')).toBe(true);
      expect(document.getElementById('plan-viz-details-title').textContent)
        .toBe('WholeStageCodegen (1)');
    } finally {
      delete window.d3;
    }
  });
