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
  buildMetricsTable, filterMetricRows, postprocessForAdditionalMetrics, getPlanVizStylesheetText
} = new Function(src + `\nreturn {
  buildMetricsTable, filterMetricRows, postprocessForAdditionalMetrics, getPlanVizStylesheetText
};`)();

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

// getPlanVizStylesheetText backs the SVG download: it must read the CSS the live page
// already loaded instead of issuing a fresh fetch, which a reverse proxy in front of the
// Spark UI (e.g. YARN's ResourceManager application proxy) can mishandle. It must also
// pull in bootstrap.min.css alongside spark-sql-viz.css since detailed-mode node labels
// and the details panel use Bootstrap's `table`/`table-bordered` classes, while skipping
// other loaded stylesheets (DataTables, vis-timeline, webui.css) that the plan SVG never
// uses. Within those two stylesheets, when given the cloned SVG about to be exported, it
// further keeps only rules whose class is actually used in that SVG (plus warns, rather
// than silently producing an unstyled download, if an expected stylesheet never loaded).
function withStyleSheets(sheets, fn) {
  const original = Object.getOwnPropertyDescriptor(Document.prototype, 'styleSheets');
  Object.defineProperty(document, 'styleSheets', { value: sheets, configurable: true });
  try {
    fn();
  } finally {
    if (original) {
      Object.defineProperty(document, 'styleSheets', original);
    } else {
      delete document.styleSheets;
    }
  }
}

// Builds a stand-in for the cloned plan SVG: a plain element exposing the given class names
// via descendants, which is all getPlanVizStylesheetText needs (querySelectorAll + classList).
function makeSvgStub(classNames) {
  const container = document.createElement('div');
  classNames.forEach((cls) => {
    const el = document.createElement('div');
    el.className = cls;
    container.appendChild(el);
  });
  return container;
}

const warnSpy = jest.spyOn(console, 'warn').mockImplementation(() => {});

afterEach(() => {
  warnSpy.mockClear();
});

test('getPlanVizStylesheetText returns "" when there are no stylesheets', function () {
  withStyleSheets([], function () {
    expect(getPlanVizStylesheetText()).toBe('');
  });
});

test('getPlanVizStylesheetText concatenates cssText across the plan viz stylesheets',
  function () {
    const sparkSqlVizSheet = {
      href: 'http://localhost:4040/static/sql/spark-sql-viz.css',
      cssRules: [{ cssText: '.node rect { fill: #cfe8fa; }' }]
    };
    const bootstrapSheet = {
      href: 'http://localhost:4040/static/bootstrap.min.css',
      cssRules: [{ cssText: '.table-bordered td { border: 1px solid #dee2e6; }' }]
    };

    withStyleSheets([sparkSqlVizSheet, bootstrapSheet], function () {
      expect(getPlanVizStylesheetText()).toBe(
        '.node rect { fill: #cfe8fa; }\n.table-bordered td { border: 1px solid #dee2e6; }\n');
    });
  });

test('getPlanVizStylesheetText skips stylesheets unrelated to the plan viz', function () {
  const sparkSqlVizSheet = {
    href: 'http://localhost:4040/static/sql/spark-sql-viz.css',
    cssRules: [{ cssText: '.node rect { fill: #cfe8fa; }' }]
  };
  const dataTablesSheet = {
    href: 'http://localhost:4040/static/dataTables.bootstrap5.min.css',
    cssRules: [{ cssText: '.dataTables_wrapper { color: red; }' }]
  };
  const inlineSheet = { href: null, cssRules: [{ cssText: '.inline { color: blue; }' }] };

  withStyleSheets([sparkSqlVizSheet, dataTablesSheet, inlineSheet], function () {
    expect(getPlanVizStylesheetText()).toBe('.node rect { fill: #cfe8fa; }\n');
  });
});

test('getPlanVizStylesheetText skips a cross-origin stylesheet instead of throwing',
  function () {
    const blockedSheet = {
      href: 'http://localhost:4040/static/bootstrap.min.css',
      get cssRules() { throw new DOMException('blocked', 'SecurityError'); }
    };
    const accessibleSheet = {
      href: 'http://localhost:4040/static/sql/spark-sql-viz.css',
      cssRules: [{ cssText: '.cluster rect { fill: #f5f5f5; }' }]
    };

    withStyleSheets([blockedSheet, accessibleSheet], function () {
      expect(getPlanVizStylesheetText()).toBe('.cluster rect { fill: #f5f5f5; }\n');
    });
  });

test('getPlanVizStylesheetText skips a stylesheet whose cssRules is falsy without throwing',
  function () {
    const nullRulesSheet = {
      href: 'http://localhost:4040/static/sql/spark-sql-viz.css',
      cssRules: null
    };
    const accessibleSheet = {
      href: 'http://localhost:4040/static/bootstrap.min.css',
      cssRules: [{ cssText: '.table { width: 100%; }' }]
    };

    withStyleSheets([nullRulesSheet, accessibleSheet], function () {
      expect(getPlanVizStylesheetText()).toBe('.table { width: 100%; }\n');
    });
  });

test('getPlanVizStylesheetText warns when an expected stylesheet never loaded', function () {
  const dataTablesSheet = {
    href: 'http://localhost:4040/static/dataTables.bootstrap5.min.css',
    cssRules: []
  };

  withStyleSheets([dataTablesSheet], function () {
    getPlanVizStylesheetText();
  });

  expect(warnSpy).toHaveBeenCalledWith(
    'Plan viz SVG download: expected stylesheet not found: /static/sql/spark-sql-viz.css');
  expect(warnSpy).toHaveBeenCalledWith(
    'Plan viz SVG download: expected stylesheet not found: /static/bootstrap.min.css');
});

test('getPlanVizStylesheetText does not warn when both expected stylesheets are present',
  function () {
    const sparkSqlVizSheet = {
      href: 'http://localhost:4040/static/sql/spark-sql-viz.css', cssRules: []
    };
    const bootstrapSheet = {
      href: 'http://localhost:4040/static/bootstrap.min.css', cssRules: []
    };

    withStyleSheets([sparkSqlVizSheet, bootstrapSheet], function () {
      getPlanVizStylesheetText();
    });

    expect(warnSpy).not.toHaveBeenCalled();
  });

// With an svg argument, getPlanVizStylesheetText(svg) narrows further to rules whose class
// is actually used in that SVG -- most of bootstrap.min.css (grid, navbar, modal, ...) would
// otherwise be embedded in every download even though the plan viz only ever uses a handful
// of table/spacing utility classes.
test('getPlanVizStylesheetText(svg) keeps a class rule only if the class is used in the svg',
  function () {
    const bootstrapSheet = {
      href: 'http://localhost:4040/static/bootstrap.min.css',
      cssRules: [
        { selectorText: '.table-bordered', cssText: '.table-bordered { border: 1px solid; }' },
        { selectorText: '.modal-backdrop', cssText: '.modal-backdrop { position: fixed; }' }
      ]
    };

    withStyleSheets([bootstrapSheet], function () {
      const svg = makeSvgStub(['table-bordered']);
      expect(getPlanVizStylesheetText(svg)).toBe('.table-bordered { border: 1px solid; }\n');
    });
  });

test('getPlanVizStylesheetText(svg) keeps rules with no class in their selector', function () {
  const sparkSqlVizSheet = {
    href: 'http://localhost:4040/static/sql/spark-sql-viz.css',
    cssRules: [{ selectorText: ':root', cssText: ':root { --bs-body-color: #212529; }' }]
  };

  withStyleSheets([sparkSqlVizSheet], function () {
    const svg = makeSvgStub([]);
    expect(getPlanVizStylesheetText(svg)).toBe(':root { --bs-body-color: #212529; }\n');
  });
});

test('getPlanVizStylesheetText(svg) keeps a :not() selector even when the negated class ' +
  'is absent from the svg', function () {
  const selectorText = 'svg text :first-child:not(.stageId-and-taskId-metrics)';
  const sparkSqlVizSheet = {
    href: 'http://localhost:4040/static/sql/spark-sql-viz.css',
    cssRules: [{ selectorText, cssText: selectorText + ' { font-weight: bold; }' }]
  };

  withStyleSheets([sparkSqlVizSheet], function () {
    // The common case: no node in the exported SVG carries .stageId-and-taskId-metrics.
    // Gating on class presence would invert the :not() selector's meaning and drop it here.
    const svg = makeSvgStub([]);
    expect(getPlanVizStylesheetText(svg)).toBe(selectorText + ' { font-weight: bold; }\n');
  });
});

test('getPlanVizStylesheetText(svg) drops rules with no selector of their own (e.g. inside ' +
  'an @media block)', function () {
  const bootstrapSheet = {
    href: 'http://localhost:4040/static/bootstrap.min.css',
    cssRules: [{ cssText: '@media (min-width: 768px) { .d-md-none { display: none; } }' }]
  };

  withStyleSheets([bootstrapSheet], function () {
    const svg = makeSvgStub([]);
    expect(getPlanVizStylesheetText(svg)).toBe('');
  });
});
